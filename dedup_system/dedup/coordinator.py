"""发布协调：规则版本、发布计划状态机、并行计划、分批推进/暂停/回退。

所有状态都在 SQLite 中，发布器重启后再跑一遍 tick 即可继续，
tick 是幂等的。多个计划入口不重叠时可以并行推进；每个入口同一时刻
至多被一个非终态计划占用，冲突的建单/回退整单拒绝。

入口本身不做状态决策，只执行 entry_tasks 台账里的任务：任务编号是
全局单调的操作序，入口只应用编号大于 applied_task_id 的任务，迟到
的旧任务永远不能覆盖后续操作的生效版本（编号围栏）。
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
NON_TERMINAL = (RUNNING, PAUSED, ROLLING_BACK)

PENDING, SWITCHING, SWITCHED = "PENDING", "SWITCHING", "SWITCHED"
RESTORING, RESTORED, SKIPPED = "RESTORING", "RESTORED", "SKIPPED"

SWITCH, RESTORE = "SWITCH", "RESTORE"
TASK_PENDING, TASK_DONE, TASK_STALE = "PENDING", "DONE", "STALE"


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


# ---------------------------------------------------------------- 计划查询

def _row_to_plan(row: sqlite3.Row | tuple) -> dict[str, Any]:
    return {"plan_id": row[0], "state": row[1], "target_rule": row[2],
            "batches": json.loads(row[3]), "created_at": row[4],
            "updated_at": row[5]}


_PLAN_COLS = ("plan_id, state, target_rule, batches_json,"
              " created_at, updated_at")


def active_plans(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """所有非终态计划（按创建时间排序），并行推进的依据。"""
    rows = conn.execute(
        f"SELECT {_PLAN_COLS} FROM plans WHERE state NOT IN (?, ?)"
        " ORDER BY created_at",
        (DONE, ROLLED_BACK),
    ).fetchall()
    return [_row_to_plan(r) for r in rows]


def active_plan(conn: sqlite3.Connection) -> dict[str, Any] | None:
    """最近创建的非终态计划；无非终态计划时返回 None。"""
    row = conn.execute(
        f"SELECT {_PLAN_COLS} FROM plans WHERE state NOT IN (?, ?)"
        " ORDER BY created_at DESC LIMIT 1",
        (DONE, ROLLED_BACK),
    ).fetchone()
    return _row_to_plan(row) if row is not None else None


def latest_plan(conn: sqlite3.Connection) -> dict[str, Any] | None:
    row = conn.execute(
        f"SELECT {_PLAN_COLS} FROM plans ORDER BY created_at DESC LIMIT 1"
    ).fetchone()
    return _row_to_plan(row) if row is not None else None


def get_plan(conn: sqlite3.Connection, plan_id: str) -> dict[str, Any] | None:
    row = conn.execute(
        f"SELECT {_PLAN_COLS} FROM plans WHERE plan_id=?", (plan_id,)
    ).fetchone()
    return _row_to_plan(row) if row is not None else None


def list_plans(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute(
        f"SELECT {_PLAN_COLS} FROM plans ORDER BY created_at"
    ).fetchall()
    return [_row_to_plan(r) for r in rows]


def _require_plan(conn: sqlite3.Connection,
                  plan_id: str | None) -> dict[str, Any]:
    plan = get_plan(conn, plan_id) if plan_id else active_plan(conn)
    if plan is None:
        raise RuntimeError("no active plan (use --plan to specify one)")
    return plan


# ---------------------------------------------------------------- 入口占用

def _entries_held_by_others(conn: sqlite3.Connection, entry_ids: list[str],
                            exclude_plan_id: str | None) -> list[str]:
    """返回 entry_ids 中被“其他非终态计划”占用的入口。"""
    if not entry_ids:
        return []
    marks = ",".join("?" for _ in entry_ids)
    sql = (
        "SELECT DISTINCT pe.entry_id FROM plan_entries pe"
        " JOIN plans p ON p.plan_id = pe.plan_id"
        " WHERE p.state NOT IN (?, ?) AND pe.entry_id IN"
        f" ({marks})"
    )
    params: list[Any] = [DONE, ROLLED_BACK, *entry_ids]
    if exclude_plan_id is not None:
        sql += " AND p.plan_id != ?"
        params.append(exclude_plan_id)
    return [r[0] for r in conn.execute(sql, params).fetchall()]


# ---------------------------------------------------------------- 计划管理

def create_plan(conn: sqlite3.Connection, target_rule: str,
                batches: list[list[str]]) -> dict[str, Any]:
    """创建发布计划并快照每个入口发布前的实际版本（回退依据）。

    与任何在途计划入口重叠即整单拒绝：不写计划、不写任务、不切换入口，
    不留部分占用。入口互不重叠的多个计划可并行存在与推进。
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        rule = conn.execute(
            "SELECT 1 FROM rules WHERE version=?", (target_rule,)
        ).fetchone()
        if rule is None:
            raise ValueError(f"unknown rule version: {target_rule}")
        flat = [e for batch in batches for e in batch]
        if len(flat) != len(set(flat)):
            raise ValueError("an entry appears in more than one batch")
        for entry_id in flat:
            if conn.execute(
                "SELECT 1 FROM entries WHERE entry_id=?", (entry_id,)
            ).fetchone() is None:
                raise ValueError(f"unknown entry: {entry_id}")
        held = _entries_held_by_others(conn, flat, exclude_plan_id=None)
        if held:
            raise RuntimeError(
                "entries already held by an in-flight plan, whole order"
                f" rejected: {sorted(held)}"
            )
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
                base = conn.execute(
                    "SELECT effective_version FROM entries WHERE entry_id=?",
                    (entry_id,),
                ).fetchone()[0]
                conn.execute(
                    "INSERT INTO plan_entries(plan_id, entry_id, batch_idx,"
                    " ordinal, base_version, state) VALUES(?,?,?,?,?,?)",
                    (plan_id, entry_id, bi, ordinal, base, PENDING),
                )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return {"plan_id": plan_id, "state": RUNNING,
            "target_rule": target_rule, "batches": batches}


def request_pause(conn: sqlite3.Connection,
                  plan_id: str | None = None) -> dict[str, Any]:
    """暂停确认：RUNNING -> PAUSED。已开始批次可收尾，不再下发新批次。

    查看/暂停/恢复/回退都按计划操作：多计划并行时用 plan_id 指定。
    """
    plan = _require_plan(conn, plan_id)
    if plan["state"] != RUNNING:
        raise RuntimeError(
            f"plan {plan['plan_id']} is not RUNNING (state={plan['state']})")
    conn.execute("UPDATE plans SET state=?, updated_at=? WHERE plan_id=?",
                 (PAUSED, time.time(), plan["plan_id"]))
    return get_plan(conn, plan["plan_id"])


def request_resume(conn: sqlite3.Connection,
                   plan_id: str | None = None) -> dict[str, Any]:
    plan = _require_plan(conn, plan_id)
    if plan["state"] != PAUSED:
        raise RuntimeError(
            f"plan {plan['plan_id']} is not PAUSED (state={plan['state']})")
    conn.execute("UPDATE plans SET state=?, updated_at=? WHERE plan_id=?",
                 (RUNNING, time.time(), plan["plan_id"]))
    return get_plan(conn, plan["plan_id"])


def _rollback_candidates(conn: sqlite3.Connection,
                         plan_id: str) -> list[dict[str, Any]]:
    """本计划实际切换过（含正在收尾）的入口；PENDING 入口不参与回退。"""
    rows = conn.execute(
        "SELECT entry_id, base_version, state FROM plan_entries"
        " WHERE plan_id=? AND state IN (?, ?)",
        (plan_id, SWITCHING, SWITCHED),
    ).fetchall()
    return [{"entry_id": r[0], "base_version": r[1], "state": r[2]}
            for r in rows]


def request_rollback(conn: sqlite3.Connection,
                     plan_id: str | None = None) -> str:
    """回退受理：返回计划状态。

    - 暂停后或发布完成后（DONE）都可发起；
    - 还有批次正在收尾（有 SWITCHING）-> 等收尾后统一回退；
    - 剩余批次保持 PENDING，永远不会开始；
    - 整单拒绝（状态不变、不下发恢复任务）的两类冲突：
      a) 候选入口与其他在途计划抢占同一入口；
      b) 候选入口被后续计划实际切换/恢复过（即使版本恰好变回去了，
         以任务台账的操作序为准，而非比较当前版本字符串）。
    """
    plan = get_plan(conn, plan_id) if plan_id else latest_plan(conn)
    if plan is None:
        raise RuntimeError("no plan to rollback")
    plan_id = plan["plan_id"]
    if plan["state"] == ROLLED_BACK:
        raise RuntimeError("plan is already rolled back")
    if plan["state"] == ROLLING_BACK:
        return plan["state"]
    if plan["state"] not in (RUNNING, PAUSED, DONE):
        raise RuntimeError(
            f"cannot rollback plan in state {plan['state']}")

    conn.execute("BEGIN IMMEDIATE")
    try:
        candidates = _rollback_candidates(conn, plan_id)
        candidate_ids = [c["entry_id"] for c in candidates]

        # 冲突 a：与在途计划抢同一入口 -> 整单拒绝
        held = _entries_held_by_others(conn, candidate_ids,
                                       exclude_plan_id=plan_id)
        if held:
            raise RuntimeError(
                "rollback conflicts with an in-flight plan on entries"
                f" {sorted(held)}, whole order rejected"
            )

        # 冲突 b：候选入口上存在晚于本计划最后一个任务的“已应用”任务
        # （后续计划实际切换/恢复过）-> 整单拒绝，哪怕版本已经变回去。
        stale: list[str] = []
        for entry_id in candidate_ids:
            global_done = conn.execute(
                "SELECT COALESCE(MAX(task_id),0) FROM entry_tasks"
                " WHERE entry_id=? AND status=?",
                (entry_id, TASK_DONE),
            ).fetchone()[0]
            own_max = conn.execute(
                "SELECT COALESCE(MAX(task_id),0) FROM entry_tasks"
                " WHERE entry_id=? AND plan_id=?",
                (entry_id, plan_id),
            ).fetchone()[0]
            if global_done > own_max:
                stale.append(entry_id)
        if stale:
            raise RuntimeError(
                "entries were switched by a later plan, rollback rejected"
                f" even if versions match: {sorted(stale)}"
            )

        conn.execute("UPDATE plans SET state=?, updated_at=? WHERE plan_id=?",
                     (ROLLING_BACK, time.time(), plan_id))
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return ROLLING_BACK


# ---------------------------------------------------------------- 任务台账

def _create_task(conn: sqlite3.Connection, plan_id: str, entry_id: str,
                 kind: str, want_version: str) -> int:
    cur = conn.execute(
        "INSERT INTO entry_tasks(entry_id, plan_id, kind, want_version,"
        " status) VALUES(?,?,?,?,?)",
        (entry_id, plan_id, kind, want_version, TASK_PENDING),
    )
    return int(cur.lastrowid)


def _task_for(conn: sqlite3.Connection, plan_id: str, entry_id: str,
              kind: str) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT task_id, want_version, status FROM entry_tasks"
        " WHERE plan_id=? AND entry_id=? AND kind=?"
        " ORDER BY task_id DESC LIMIT 1",
        (plan_id, entry_id, kind),
    ).fetchone()
    if row is None:
        return None
    return {"task_id": row[0], "want_version": row[1], "status": row[2]}


def _set_entry_state(conn, plan_id, entry_id, state):
    conn.execute(
        "UPDATE plan_entries SET state=? WHERE plan_id=? AND entry_id=?",
        (state, plan_id, entry_id),
    )


# ---------------------------------------------------------------- 状态机推进

def _advance_plan(conn: sqlite3.Connection, plan: dict[str, Any]) -> bool:
    """推进单个计划一步，返回是否有变更。批次门控严格按本计划执行。"""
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
        # 1) 收尾进行中的切换：入口已应用任务且实际生效目标版本即确认
        for e in entries:
            if e["state"] != SWITCHING:
                continue
            task = _task_for(conn, plan_id, e["entry_id"], SWITCH)
            if task is None or task["status"] != TASK_DONE:
                continue
            if not store.backfill_ready(conn, e["entry_id"], target):
                continue
            if store.effective_version(conn, e["entry_id"]) == target:
                _set_entry_state(conn, plan_id, e["entry_id"], SWITCHED)
                changed = True

        # 2) 仅 RUNNING 时按批次顺序下发新切换（并行计划各自独立门控）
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
                # 上一批全部 SWITCHED 才会走到这里。先把本批标记为
                # SWITCHING 并下发台账任务：入口进程回填后实际切换，
                # 准备期间继续按旧规则接入。
                for e in group:
                    _create_task(conn, plan_id, e["entry_id"],
                                 SWITCH, target)
                    _set_entry_state(conn, plan_id, e["entry_id"],
                                     SWITCHING)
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
                task = _task_for(conn, plan_id, e["entry_id"], SWITCH)
                if task is None or task["status"] != TASK_DONE:
                    continue
                if not store.backfill_ready(conn, e["entry_id"], target):
                    continue
                if store.effective_version(conn, e["entry_id"]) == target:
                    _set_entry_state(conn, plan_id, e["entry_id"], SWITCHED)
                    changed = True
        else:
            # 2) 本次发布中所有实际切换过的入口恢复到各自 base_version。
            #    tick 只创建 RESTORE 任务并置 RESTORING；入口实际更新生效
            #    版本后，下一轮 tick 核对实际版本再确认 RESTORED。
            for e in entries:
                if e["state"] == SWITCHED:
                    if _task_for(conn, plan_id, e["entry_id"],
                                 RESTORE) is None:
                        _create_task(conn, plan_id, e["entry_id"],
                                     RESTORE, e["base_version"])
                    _set_entry_state(conn, plan_id, e["entry_id"],
                                     RESTORING)
                    changed = True
                elif e["state"] == RESTORING:
                    task = _task_for(conn, plan_id, e["entry_id"], RESTORE)
                    if task is not None and task["status"] == TASK_DONE \
                            and store.effective_version(
                                conn, e["entry_id"]) == e["base_version"]:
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
    return changed


def tick(conn: sqlite3.Connection) -> dict[str, Any] | None:
    """推进一次状态机。幂等，发布器循环调用，重启后继续。

    一轮内依次推进所有非终态计划：入口互不重叠的计划因此并行推进，
    每个计划仍保持自己的批次门控与暂停/回退语义。
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        plans = active_plans(conn)
        changed = False
        for plan in plans:
            if _advance_plan(conn, plan):
                changed = True
        if changed:
            conn.execute(
                "UPDATE plans SET updated_at=? WHERE state NOT IN (?, ?)",
                (time.time(), DONE, ROLLED_BACK),
            )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return active_plan(conn)


# ---------------------------------------------------------------- 进度查询

def _progress(conn: sqlite3.Connection, plan: dict[str, Any]) -> dict[str, Any]:
    rows = conn.execute(
        "SELECT entry_id, batch_idx, ordinal, base_version, state"
        " FROM plan_entries WHERE plan_id=? ORDER BY batch_idx, ordinal",
        (plan["plan_id"],),
    ).fetchall()
    plan["entries"] = [
        {"entry_id": r[0], "batch_idx": r[1], "ordinal": r[2],
         "base_version": r[3], "state": r[4]}
        for r in rows
    ]
    actual = {r[0]: r[1] for r in conn.execute(
        "SELECT entry_id, effective_version FROM entries").fetchall()}
    for e in plan["entries"]:
        e["actual_version"] = actual.get(e["entry_id"])
    return plan


def plan_progress_all(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """全部计划的进度（含终态），按创建时间排序。"""
    return [_progress(conn, p) for p in list_plans(conn)]


def plan_progress(conn: sqlite3.Connection) -> dict[str, Any] | None:
    """最近一次计划的进度；无任何计划时返回 None。"""
    plan = active_plan(conn) or latest_plan(conn)
    if plan is None:
        return None
    return _progress(conn, plan)
