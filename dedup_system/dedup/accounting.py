"""分阶段记账：入口每次实际规则变更另起一段，段内累计接纳数/判重数。

语义（与需求逐条对应）：
- 按计划编号可查各入口实际启用新规则、实际回退后的接纳数与判重数；
  计划结束后段行保留，后续有新计划也能查旧账。
- 回退到同一旧版本也另起一段；每段在该入口下一次“实际变更”时结清。
- 段的归属只取决于段开启时的实际阶段（SWITCHING/RESTORING），
  发布器掉线或尚未确认（plan_entries 状态未推进）不影响记账。
- 入口重启、消息出窗（滑动淘汰）都不改历史计数；重投只累加判重数、
  不占接纳窗口（见 store.ingest）。
- 段行数量只随实际阶段数增长，与消息投递量无关。
"""
from __future__ import annotations

import json
import sqlite3
import time
from typing import Any

from . import coordinator as co

BASELINE, SWITCH, ROLLBACK = "BASELINE", "SWITCH", "ROLLBACK"


# ---------------------------------------------------------------- 段生命周期

def open_initial_segment(conn: sqlite3.Connection, entry_id: str,
                         version: str, now: float | None = None) -> None:
    """入口首次注册时开立基线段。已存在任何段（重启场景）则不动。

    调用方须已持有写事务（register_entry 在 BEGIN IMMEDIATE 内调用）。
    """
    exists = conn.execute(
        "SELECT 1 FROM entry_phase_segments WHERE entry_id=? LIMIT 1",
        (entry_id,),
    ).fetchone()
    if exists is not None:
        return
    ts = time.time() if now is None else now
    conn.execute(
        "INSERT INTO entry_phase_segments(entry_id, plan_id, phase_kind,"
        " rule_version, started_at, ended_at, accepted_count, duplicate_count)"
        " VALUES(?,NULL,?,?,?,NULL,0,0)",
        (entry_id, BASELINE, version, ts),
    )


def _close_open_segments(conn: sqlite3.Connection, entry_id: str,
                         now: float) -> None:
    """结清该入口当前所有未结清段（正常只有一个；结清即到下一次实际变更为止）。"""
    conn.execute(
        "UPDATE entry_phase_segments SET ended_at=?"
        " WHERE entry_id=? AND ended_at IS NULL",
        (now, entry_id),
    )


def _open_segment(conn: sqlite3.Connection, entry_id: str,
                  plan_id: str | None, phase_kind: str, version: str,
                  now: float) -> int:
    cur = conn.execute(
        "INSERT INTO entry_phase_segments(entry_id, plan_id, phase_kind,"
        " rule_version, started_at, ended_at, accepted_count, duplicate_count)"
        " VALUES(?,?,?,?,?,NULL,0,0)",
        (entry_id, plan_id, phase_kind, version, now),
    )
    return int(cur.lastrowid)


def _classify_phase(conn: sqlite3.Connection, entry_id: str,
                    new_version: str) -> tuple[str | None, str]:
    """按判重当时的实际阶段判定新段归属：(plan_id, phase_kind)。

    以当前唯一未终态计划中该入口的 plan_entries 状态为准：
    SWITCHING -> 实际启用新规则（SWITCH）；RESTORING -> 实际回退（ROLLBACK）。
    没有在途计划或入口不在计划内时，记为不归属计划的基线段。
    """
    plan = co.active_plan(conn)
    if plan is None:
        return None, BASELINE
    row = conn.execute(
        "SELECT state FROM plan_entries WHERE plan_id=? AND entry_id=?",
        (plan["plan_id"], entry_id),
    ).fetchone()
    if row is None:
        return None, BASELINE
    if row[0] == co.RESTORING:
        return plan["plan_id"], ROLLBACK
    if row[0] == co.SWITCHING:
        return plan["plan_id"], SWITCH
    # 兜底：状态尚未推进但版本已变化（如绕过状态机的直接变更），按实际版本判定
    if new_version == plan["target_rule"]:
        return plan["plan_id"], SWITCH
    return plan["plan_id"], ROLLBACK


def apply_effective_version(conn: sqlite3.Connection, entry_id: str,
                            new_version: str) -> bool:
    """实际生效版本变更的唯一入口：版本未变返回 False；有实际变更则在同一
    个写事务里结清旧段、另开新段并更新 entries 单行，返回 True。

    阶段边界与 entries 更新原子提交，并发接入时不会读到“版本已换、段未换”
    的中间态。
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            "SELECT effective_version FROM entries WHERE entry_id=?",
            (entry_id,),
        ).fetchone()
        if row is None:
            raise ValueError(f"unknown entry: {entry_id}")
        if row[0] == new_version:
            conn.execute("COMMIT")
            return False
        now = time.time()
        plan_id, phase_kind = _classify_phase(conn, entry_id, new_version)
        _close_open_segments(conn, entry_id, now)
        _open_segment(conn, entry_id, plan_id, phase_kind, new_version, now)
        conn.execute(
            "UPDATE entries SET effective_version=? WHERE entry_id=?",
            (new_version, entry_id),
        )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return True


def restore_effective_version(conn: sqlite3.Connection, entry_id: str,
                              base_version: str) -> bool:
    """回退落地：RESTORING 任务的实际版本更新（同样走分段事务）。"""
    return apply_effective_version(conn, entry_id, base_version)


def active_segment_id(conn: sqlite3.Connection, entry_id: str) -> int:
    """返回入口当前未结清段 ID。必须在调用方事务内执行（ingest 同事务记账）。"""
    row = conn.execute(
        "SELECT segment_id FROM entry_phase_segments"
        " WHERE entry_id=? AND ended_at IS NULL"
        " ORDER BY segment_id DESC LIMIT 1",
        (entry_id,),
    ).fetchone()
    if row is None:  # 防御：历史库无段时补开基线，保证记账不丢
        version = conn.execute(
            "SELECT effective_version FROM entries WHERE entry_id=?",
            (entry_id,),
        ).fetchone()[0]
        seg_id = _open_segment(conn, entry_id, None, BASELINE, version,
                               time.time())
        return seg_id
    return int(row[0])


def bump_accepted(conn: sqlite3.Connection, segment_id: int) -> None:
    conn.execute(
        "UPDATE entry_phase_segments SET accepted_count=accepted_count+1"
        " WHERE segment_id=?",
        (segment_id,),
    )


def bump_duplicate(conn: sqlite3.Connection, segment_id: int) -> None:
    """重投/重复投递：只累加判重数，不写消息、不占接纳窗口。"""
    conn.execute(
        "UPDATE entry_phase_segments SET duplicate_count=duplicate_count+1"
        " WHERE segment_id=?",
        (segment_id,),
    )


# ---------------------------------------------------------------- 查询

def plan_ledger(conn: sqlite3.Connection, plan_id: str) -> dict[str, Any]:
    """按计划编号查旧账：该计划涉及的每个入口的 SWITCH/ROLLBACK 段及计数。

    只走 idx_segments_plan 索引区间扫描，开销随该计划的阶段规模变化，
    与总投递量、其他计划的段数无关。
    """
    plan_row = conn.execute(
        "SELECT plan_id, state, target_rule, batches_json, created_at"
        " FROM plans WHERE plan_id=?",
        (plan_id,),
    ).fetchone()
    if plan_row is None:
        raise ValueError(f"unknown plan: {plan_id}")
    rows = conn.execute(
        "SELECT segment_id, entry_id, phase_kind, rule_version, started_at,"
        " ended_at, accepted_count, duplicate_count"
        " FROM entry_phase_segments WHERE plan_id=?"
        " ORDER BY entry_id, segment_id",
        (plan_id,),
    ).fetchall()
    entries: dict[str, dict[str, Any]] = {}
    totals = {"switch": {"accepted": 0, "duplicate": 0, "segments": 0},
              "rollback": {"accepted": 0, "duplicate": 0, "segments": 0}}
    for r in rows:
        seg = {"segment_id": r[0], "phase_kind": r[2],
               "rule_version": r[3], "started_at": r[4], "ended_at": r[5],
               "accepted": r[6], "duplicate": r[7], "settled": r[5] is not None}
        bucket = entries.setdefault(r[1], {"switch": [], "rollback": []})
        bucket["rollback" if r[2] == ROLLBACK else "switch"].append(seg)
        key = "rollback" if r[2] == ROLLBACK else "switch"
        totals[key]["accepted"] += r[6]
        totals[key]["duplicate"] += r[7]
        totals[key]["segments"] += 1
    return {
        "plan_id": plan_row[0],
        "state": plan_row[1],
        "target_rule": plan_row[2],
        "batches": json.loads(plan_row[3]),
        "created_at": plan_row[4],
        "entries": entries,
        "totals": totals,
    }


def entry_ledger(conn: sqlite3.Connection, entry_id: str) -> list[dict[str, Any]]:
    """查单个入口的全量段（含基线段），按时间顺序。"""
    rows = conn.execute(
        "SELECT segment_id, plan_id, phase_kind, rule_version, started_at,"
        " ended_at, accepted_count, duplicate_count"
        " FROM entry_phase_segments WHERE entry_id=?"
        " ORDER BY segment_id",
        (entry_id,),
    ).fetchall()
    return [
        {"segment_id": r[0], "plan_id": r[1], "phase_kind": r[2],
         "rule_version": r[3], "started_at": r[4], "ended_at": r[5],
         "accepted": r[6], "duplicate": r[7], "settled": r[5] is not None}
        for r in rows
    ]


def list_plans(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT plan_id, state, target_rule, created_at"
        " FROM plans ORDER BY created_at"
    ).fetchall()
    return [{"plan_id": r[0], "state": r[1], "target_rule": r[2],
             "created_at": r[3]} for r in rows]


def segment_row_count(conn: sqlite3.Connection) -> int:
    return conn.execute(
        "SELECT COUNT(*) FROM entry_phase_segments"
    ).fetchone()[0]


def explain_plan_query_uses_index(conn: sqlite3.Connection) -> bool:
    """供测试断言：按计划查账走索引而非全表 SCAN。"""
    plan_rows = conn.execute(
        "EXPLAIN QUERY PLAN SELECT entry_id, phase_kind, accepted_count,"
        " duplicate_count FROM entry_phase_segments WHERE plan_id=?"
        " ORDER BY entry_id, segment_id",
        ("plan-x",),
    ).fetchall()
    return all("SCAN" not in p[3] or "COVERING" in p[3].upper()
               for p in plan_rows)
