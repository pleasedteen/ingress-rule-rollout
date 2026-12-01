"""发布协调：规则版本、发布计划状态机、分批推进/暂停/回退、进度查询。

所有状态都在 SQLite 中，发布器重启后再跑一遍 tick 即可继续，
tick 是幂等的；入口进程只负责执行任务表（entries.effective_version
的变更），不参与状态决策。
"""
from __future__ import annotations

import json
import sqlite3
import time
import uuid
from typing import Any

from . import store

RUNNING, PAUSED, ROLLING_BACK = "RUNNING", "PAUSED", "ROLLING_BACK"
DONE, ROLLED_BACK = "DONE", "ROLLED_BACK"
TERMINAL = (DONE, ROLLED_BACK)

PENDING, SWITCHING, SWITCHED = "PENDING", "SWITCHING", "SWITCHED"
RESTORING, RESTORED, SKIPPED = "RESTORING", "RESTORED", "SKIPPED"


# ---------------------------------------------------------------- 规则管理

def add_rule(conn: sqlite3.Connection, version: str, attrs: list[str]) -> None:
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "INSERT INTO rules(version, attrs_json, created_at) VALUES(?,?,?)",
            (version, json.dumps(attrs, ensure_ascii=False), time.time()),
        )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


def list_rules(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT version, attrs_json, created_at FROM rules"
        " ORDER BY created_at, version"
    ).fetchall()
    return [{"version": v, "attrs": json.loads(a), "created_at": c}
            for v, a, c in rows]


# ---------------------------------------------------------------- 计划管理

def active_plan(conn: sqlite3.Connection) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT plan_id, state, target_rule, batches_json, created_at, updated_at"
        " FROM plans WHERE state NOT IN (?, ?)",
        (DONE, ROLLED_BACK),
    ).fetchone()
    if row is None:
        return None
    return {"plan_id": row[0], "state": row[1], "target_rule": row[2],
            "batches": json.loads(row[3]), "created_at": row[4],
            "updated_at": row[5]}


def create_plan(conn: sqlite3.Connection, target_rule: str,
                batches: list[list[str]]) -> dict[str, Any]:
    """创建发布计划并快照每个入口发布前的实际版本（回退依据）。"""
    conn.execute("BEGIN IMMEDIATE")
    try:
        if active_plan(conn) is not None:
            raise RuntimeError("another plan is already active")
        rule = conn.execute(
            "SELECT 1 FROM rules WHERE version=?", (target_rule,)
        ).fetchone()
        if rule is None:
            raise ValueError(f"unknown rule version: {target_rule}")
        flat = [e for batch in batches for e in batch]
        if len(flat) != len(set(flat)):
            raise ValueError("an entry appears in more than one batch")
        now = time.time()
        plan_id = f"plan-{uuid.uuid4().hex[:12]}"
        conn.execute(
            "INSERT INTO plans(plan_id, state, target_rule, batches_json,"
            " created_at, updated_at) VALUES(?,?,?,?,?,?)",
            (plan_id, RUNNING, target_rule,
             json.dumps(batches, ensure_ascii=False), now, now),
        )
        for bi, batch in enumerate(batches):
            for ordinal, entry_id in enumerate(batch):
                row = conn.execute(
                    "SELECT effective_version FROM entries WHERE entry_id=?",
                    (entry_id,),
                ).fetchone()
                if row is None:
                    raise ValueError(f"unknown entry: {entry_id}")
                conn.execute(
                    "INSERT INTO plan_entries(plan_id, entry_id, batch_idx,"
                    " ordinal, base_version, state) VALUES(?,?,?,?,?,?)",
                    (plan_id, entry_id, bi, ordinal, row[0], PENDING),
                )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return {"plan_id": plan_id, "state": RUNNING,
            "target_rule": target_rule, "batches": batches}


def request_pause(conn: sqlite3.Connection) -> None:
    """暂停确认：RUNNING -> PAUSED。已开始批次可收尾，不再下发新批次。"""
    plan = active_plan(conn)
    if plan is None or plan["state"] != RUNNING:
        raise RuntimeError("no RUNNING plan to pause")
    conn.execute("UPDATE plans SET state=?, updated_at=? WHERE plan_id=?",
                 (PAUSED, time.time(), plan["plan_id"]))


def request_resume(conn: sqlite3.Connection) -> None:
    plan = active_plan(conn)
    if plan is None or plan["state"] != PAUSED:
        raise RuntimeError("no PAUSED plan to resume")
    conn.execute("UPDATE plans SET state=?, updated_at=? WHERE plan_id=?",
                 (RUNNING, time.time(), plan["plan_id"]))


def latest_plan(conn: sqlite3.Connection) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT plan_id, state, target_rule, batches_json, created_at, updated_at"
        " FROM plans ORDER BY created_at DESC LIMIT 1"
    ).fetchone()
    if row is None:
        return None
    return {"plan_id": row[0], "state": row[1], "target_rule": row[2],
            "batches": json.loads(row[3]), "created_at": row[4],
            "updated_at": row[5]}


def request_rollback(conn: sqlite3.Connection) -> str:
    """回退受理：返回计划状态。

    - 暂停后或发布完成后（DONE）都可发起；
    - 还有批次正在收尾（有 SWITCHING）-> 等收尾后统一回退；
    - 剩余批次保持 PENDING，永远不会开始。
    """
    plan = latest_plan(conn)
    if plan is None:
        raise RuntimeError("no plan to rollback")
    if plan["state"] == ROLLED_BACK:
        raise RuntimeError("latest plan is already rolled back")
    if plan["state"] == ROLLING_BACK:
        return plan["state"]
    if plan["state"] not in (RUNNING, PAUSED, DONE):
        raise RuntimeError(
            f"cannot rollback plan in state {plan['state']}")
    conn.execute("BEGIN IMMEDIATE")
    try:
        # 有正在收尾的批次时先等其全部启用新规则，再统一回退；
        # 否则下一轮 tick 立即下发恢复任务。DONE 计划无在途批次，直接回退。
        conn.execute("UPDATE plans SET state=?, updated_at=? WHERE plan_id=?",
                     (ROLLING_BACK, time.time(), plan["plan_id"]))
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return ROLLING_BACK


# ---------------------------------------------------------------- 状态机推进

def _set_entry_state(conn, plan_id, entry_id, state):
    conn.execute(
        "UPDATE plan_entries SET state=? WHERE plan_id=? AND entry_id=?",
        (state, plan_id, entry_id),
    )


def tick(conn: sqlite3.Connection) -> dict[str, Any] | None:
    """推进一次状态机。幂等，发布器循环调用，重启后继续。"""
    conn.execute("BEGIN IMMEDIATE")
    try:
        plan = active_plan(conn)
        if plan is None:
            conn.execute("COMMIT")
            return None
        plan_id, state = plan["plan_id"], plan["state"]
        target = plan["target_rule"]
        rows = conn.execute(
            "SELECT entry_id, batch_idx, ordinal, base_version, state"
            " FROM plan_entries WHERE plan_id=?"
            " ORDER BY batch_idx, ordinal",
            (plan_id,),
        ).fetchall()
        entries = [
            {"entry_id": r[0], "batch_idx": r[1], "ordinal": r[2],
             "base_version": r[3], "state": r[4]}
            for r in rows
        ]
        changed = False

        if state in (RUNNING, PAUSED):
            # 1) 收尾进行中的切换：批次准备完成且入口已实际生效即确认
            for e in entries:
                if e["state"] != SWITCHING:
                    continue
                if not store.prepare_ready(conn, plan_id, e["entry_id"],
                                            target):
                    continue
                actual = store.effective_version(conn, e["entry_id"])
                if actual == target:
                    _set_entry_state(conn, plan_id, e["entry_id"], SWITCHED)
                    changed = True

            # 2) 仅 RUNNING 时按批次顺序下发新切换
            if state == RUNNING:
                batches: dict[int, list[dict]] = {}
                for e in entries:
                    batches.setdefault(e["batch_idx"], []).append(e)
                for bi in sorted(batches):
                    group = batches[bi]
                    if any(e["state"] in (SWITCHING, RESTORING)
                           for e in group):
                        break  # 本批还在收尾，后续批次不能开始
                    if all(e["state"] == SWITCHED for e in group):
                        continue  # 本批已全部启用，看后续批次
                    if any(e["state"] != PENDING for e in group):
                        break
                    # 上一批全部 SWITCHED 才会走到这里（前面的批均已完成）。
                    # 批次开始：先建本批的按批准备游标，入口进程随后分块
                    # 构建目标版本索引；准备期间入口继续按旧规则接入，
                    # 回填完成后才实际更新生效版本（重启可续跑）。
                    for e in group:
                        _set_entry_state(conn, plan_id, e["entry_id"],
                                         SWITCHING)
                        store.start_batch_prep(conn, plan_id, e["entry_id"],
                                               target, bi)
                        changed = True
                    break  # 本批开始后即停，下轮再推进确认与后续批次

            # 3) 全部切换完成
            if all(e["state"] in (SWITCHED, SKIPPED) for e in entries):
                conn.execute(
                    "UPDATE plans SET state=?, updated_at=? WHERE plan_id=?",
                    (DONE, time.time(), plan_id),
                )
                changed = True

        elif state == ROLLING_BACK:
            # 1) 先等正在收尾的切换全部实际启用新规则
            switching = [e for e in entries if e["state"] == SWITCHING]
            if switching:
                for e in switching:
                    if not store.prepare_ready(conn, plan_id, e["entry_id"],
                                                target):
                        continue
                    actual = store.effective_version(conn, e["entry_id"])
                    if actual == target:
                        _set_entry_state(conn, plan_id, e["entry_id"], SWITCHED)
                        changed = True
            else:
                # 2) 本次发布中所有实际切换过的入口恢复到发布前版本。
                #    tick 只下发 RESTORING；入口进程实际更新生效版本后，
                #    下一轮 tick 核对实际版本再确认 RESTORED（重启可继续）。
                for e in entries:
                    if e["state"] == SWITCHED:
                        _set_entry_state(conn, plan_id, e["entry_id"],
                                         RESTORING)
                        changed = True
                    elif e["state"] == RESTORING:
                        actual = store.effective_version(conn, e["entry_id"])
                        if actual == e["base_version"]:
                            _set_entry_state(conn, plan_id, e["entry_id"],
                                             RESTORED)
                            changed = True
                # 3) 所有目标入口实际恢复 -> 回退完成；剩余批次保持 PENDING
                targets = [e for e in entries
                           if e["state"] in (SWITCHED, RESTORING, RESTORED)]
                if not targets or all(e["state"] == RESTORED
                                      for e in targets):
                    conn.execute(
                        "UPDATE plans SET state=?, updated_at=? WHERE plan_id=?",
                        (ROLLED_BACK, time.time(), plan_id),
                    )
                    changed = True

        if changed:
            conn.execute("UPDATE plans SET updated_at=? WHERE plan_id=?",
                         (time.time(), plan_id))
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return active_plan(conn)


# ---------------------------------------------------------------- 进度查询

def plan_progress(conn: sqlite3.Connection) -> dict[str, Any] | None:
    """最近一次计划的进度；无任何计划时返回 None。"""
    plan = active_plan(conn)
    finished_plan_row = conn.execute(
        "SELECT plan_id, state, target_rule, batches_json, updated_at"
        " FROM plans ORDER BY updated_at DESC LIMIT 1"
    ).fetchone()
    if plan is None and finished_plan_row is None:
        return None
    if plan is not None:
        src = plan
    else:
        src = {"plan_id": finished_plan_row[0], "state": finished_plan_row[1],
               "target_rule": finished_plan_row[2],
               "batches": json.loads(finished_plan_row[3])}
    rows = conn.execute(
        "SELECT entry_id, batch_idx, ordinal, base_version, state"
        " FROM plan_entries WHERE plan_id=? ORDER BY batch_idx, ordinal",
        (src["plan_id"],),
    ).fetchall()
    src["entries"] = [
        {"entry_id": r[0], "batch_idx": r[1], "ordinal": r[2],
         "base_version": r[3], "state": r[4]}
        for r in rows
    ]
    # 附入口当前实际生效版本与按批准备游标
    actual = {r[0]: r[1] for r in conn.execute(
        "SELECT entry_id, effective_version FROM entries").fetchall()}
    prep = store.prep_progress(conn, src["plan_id"])
    for e in src["entries"]:
        e["actual_version"] = actual.get(e["entry_id"])
        e["prep"] = prep.get(e["entry_id"])
    return src
