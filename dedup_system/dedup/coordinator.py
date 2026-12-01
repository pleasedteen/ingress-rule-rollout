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

from . import gray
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

def _plan_row_to_dict(row: tuple[Any, ...]) -> dict[str, Any]:
    return {"plan_id": row[0], "state": row[1], "target_rule": row[2],
            "batches": json.loads(row[3]), "gray_sample_n": row[4],
            "gray_trip_k": row[5], "fuse_reason": row[6],
            "created_at": row[7], "updated_at": row[8]}


_PLAN_COLS = ("plan_id, state, target_rule, batches_json,"
              " gray_sample_n, gray_trip_k, fuse_reason,"
              " created_at, updated_at")


def active_plan(conn: sqlite3.Connection) -> dict[str, Any] | None:
    row = conn.execute(
        f"SELECT {_PLAN_COLS} FROM plans WHERE state NOT IN (?, ?)",
        (DONE, ROLLED_BACK),
    ).fetchone()
    return None if row is None else _plan_row_to_dict(row)


def create_plan(conn: sqlite3.Connection, target_rule: str,
                batches: list[list[str]],
                gray_sample_n: int | None = None,
                gray_trip_k: int | None = None,
                gray: dict[str, Any] | tuple[int, int] | str | None = None,
                **gray_aliases: Any) -> dict[str, Any]:
    """创建发布计划并快照每个入口发布前的实际版本（回退依据）。

    可选灰度门槛：``gray_sample_n=N``（每入口切换后采集前 N 次有效判重）
    与 ``gray_trip_k=K``（“新拦旧纳”累计达 K 即触线熔断）必须同时给出；
    都为 None 时关闭灰度，状态机走原始的“切换即确认”路径。

    为兼容不同调用习惯，也接受 ``gray={"sample_n": N, "trip_k": K}``、
    ``gray=(N, K)``、``gray="N:K"``，或关键字别名 ``gray_n/gray_k``、
    ``sample_n/trip_k``、``n/k``、``trip_hits/threshold`` 等。
    """
    # 1) 显式 gray= 配置对象
    if gray is not None:
        if isinstance(gray, str):
            gn, gk = gray.split(":", 1)
            gray_sample_n, gray_trip_k = int(gn), int(gk)
        elif isinstance(gray, (tuple, list)):
            gray_sample_n, gray_trip_k = int(gray[0]), int(gray[1])
        elif isinstance(gray, dict):
            gray_sample_n = gray_sample_n or gray.get(
                "gray_sample_n", gray.get("sample_n", gray.get("n")))
            gray_trip_k = gray_trip_k or gray.get(
                "gray_trip_k", gray.get("trip_k",
                                        gray.get("trip_hits", gray.get("k"))))
        else:
            raise ValueError("gray 配置必须是 N:K 字符串、(N,K) 或 dict")
    # 2) 关键字别名
    n_alias = ("gray_n", "sample_n", "samples", "n", "gray_sample")
    k_alias = ("gray_k", "trip_k", "trip_hits", "trip_count",
               "threshold", "k")
    for key, value in gray_aliases.items():
        if value is None:
            continue
        if key in n_alias and gray_sample_n is None:
            gray_sample_n = value
        elif key in k_alias and gray_trip_k is None:
            gray_trip_k = value
        elif key not in n_alias and key not in k_alias:
            raise TypeError(f"create_plan() 收到未知参数: {key!r}")

    if (gray_sample_n is None) != (gray_trip_k is None):
        raise ValueError("灰度门槛需要同时配置样本数 N 与触线次数 K")
    if gray_sample_n is not None:
        gray_sample_n = int(gray_sample_n)
        gray_trip_k = int(gray_trip_k)  # type: ignore[arg-type]
        if gray_sample_n < 1 or gray_trip_k < 1:  # type: ignore[operator]
            raise ValueError("灰度样本数 N 与触线次数 K 都必须是正整数")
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
            " gray_sample_n, gray_trip_k, fuse_reason,"
            " created_at, updated_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (plan_id, RUNNING, target_rule,
             json.dumps(batches, ensure_ascii=False),
             gray_sample_n, gray_trip_k, None, now, now),
        )
        for bi, batch in enumerate(batches):
            for ordinal, entry_id in enumerate(batch):
                row = conn.execute(
                    "SELECT effective_version FROM entries WHERE entry_id=?",
                    (entry_id,),
                ).fetchone()
                if row is None:
                    raise ValueError(f"unknown entry: {entry_id}")
                base_version = row[0]
                conn.execute(
                    "INSERT INTO plan_entries(plan_id, entry_id, batch_idx,"
                    " ordinal, base_version, state) VALUES(?,?,?,?,?,?)",
                    (plan_id, entry_id, bi, ordinal, base_version, PENDING),
                )
                if gray_sample_n is not None:
                    # 采样边界随计划持久化：重启后样本账与对照口径不丢。
                    conn.execute(
                        "INSERT INTO gray_samples(plan_id, entry_id,"
                        " base_version, target_rule, samples, hits, tripped,"
                        " updated_at) VALUES(?,?,?,?,0,0,0,?)",
                        (plan_id, entry_id, base_version, target_rule, now),
                    )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return {"plan_id": plan_id, "state": RUNNING,
            "target_rule": target_rule, "batches": batches,
            "gray_sample_n": gray_sample_n, "gray_trip_k": gray_trip_k}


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
        f"SELECT {_PLAN_COLS} FROM plans ORDER BY created_at DESC LIMIT 1"
    ).fetchone()
    return None if row is None else _plan_row_to_dict(row)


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
        conn.execute(
            "UPDATE plans SET state=?, fuse_reason='manual', updated_at=?"
            " WHERE plan_id=?",
            (ROLLING_BACK, time.time(), plan["plan_id"]),
        )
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
            gray_n = plan.get("gray_sample_n")
            gray_on = gray_n is not None
            gray_k = plan.get("gray_trip_k")

            # 1) 收尾进行中的切换：回填完成且入口已实际生效即确认。
            #    灰度开启时还要等该入口独立采满 N 次有效判重且未触线，
            #    才把 SWITCHING 确认成 SWITCHED（批次门控据此放行下一批）。
            for e in entries:
                if e["state"] != SWITCHING:
                    continue
                if not store.backfill_ready(conn, e["entry_id"], target):
                    continue
                actual = store.effective_version(conn, e["entry_id"])
                if actual != target:
                    continue
                if not gray_on:
                    _set_entry_state(conn, plan_id, e["entry_id"], SWITCHED)
                    changed = True
                    continue
                grow = conn.execute(
                    "SELECT samples, tripped FROM gray_samples"
                    " WHERE plan_id=? AND entry_id=?",
                    (plan_id, e["entry_id"]),
                ).fetchone()
                if grow is None:  # 防御：建计划时已预建采样行
                    conn.execute(
                        "INSERT INTO gray_samples(plan_id, entry_id,"
                        " base_version, target_rule, samples, hits, tripped,"
                        " updated_at)"
                        " VALUES(?,?,?,?,0,0,0,?)",
                        (plan_id, e["entry_id"], e["base_version"], target,
                         time.time()),
                    )
                    samples, tripped = 0, 0
                else:
                    samples, tripped = grow
                if tripped:
                    continue  # 触线熔断在本块末尾统一受理
                if samples >= gray_n:
                    _set_entry_state(conn, plan_id, e["entry_id"], SWITCHED)
                    changed = True

            # 1.5) 灰度触线 -> 自动熔断：任一入口触线即停止放行，
            #      计划转入与手动回退相同的 ROLLING_BACK 流程——
            #      先等当前批全部实际启用新规则，再把本次实际切换过的
            #      入口统一恢复到各自发布前版本（见下方 ROLLING_BACK 分支）。
            fused = False
            if gray_on:
                trip = conn.execute(
                    "SELECT entry_id FROM gray_samples"
                    " WHERE plan_id=? AND tripped=1 LIMIT 1",
                    (plan_id,),
                ).fetchone()
                if trip is not None:
                    conn.execute(
                        "UPDATE plans SET state=?, fuse_reason='gray_trip',"
                        " updated_at=? WHERE plan_id=?",
                        (ROLLING_BACK, time.time(), plan_id),
                    )
                    fused = True
                    changed = True

            # 2) 仅 RUNNING 且未触发熔断时按批次顺序下发新切换
            if state == RUNNING and not fused:
                batches: dict[int, list[dict]] = {}
                for e in entries:
                    batches.setdefault(e["batch_idx"], []).append(e)
                for bi in sorted(batches):
                    group = batches[bi]
                    if any(e["state"] in (SWITCHING, RESTORING)
                           for e in group):
                        break  # 本批还在收尾/灰度采集中，后续批次不能开始
                    if all(e["state"] == SWITCHED for e in group):
                        continue  # 本批已全部过闸，看后续批次
                    if any(e["state"] != PENDING for e in group):
                        break
                    # 上一批全部 SWITCHED 才会走到这里（前面的批均已完成）。
                    # 先把本批标记为 SWITCHING：入口进程随后分块回填，
                    # 回填完成后实际更新生效版本（准备期间继续按旧规则接入）。
                    # 灰度模式下 SWITCHING 同时表示“切换后采样中”，
                    # 采满 N 且无触线才会在步骤 1 被确认成 SWITCHED。
                    for e in group:
                        _set_entry_state(conn, plan_id, e["entry_id"],
                                         SWITCHING)
                        changed = True
                    break  # 本批开始后即停，下轮再推进确认与后续批次

            # 3) 全部切换完成（灰度计划要求每个入口都采满且未触线）
            if not fused and all(
                    e["state"] in (SWITCHED, SKIPPED) for e in entries):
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
                    if not store.backfill_ready(conn, e["entry_id"], target):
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
        "SELECT plan_id, state, target_rule, batches_json,"
        " gray_sample_n, gray_trip_k, fuse_reason, updated_at"
        " FROM plans ORDER BY updated_at DESC LIMIT 1"
    ).fetchone()
    if plan is None and finished_plan_row is None:
        return None
    if plan is not None:
        src = plan
    else:
        src = {"plan_id": finished_plan_row[0], "state": finished_plan_row[1],
               "target_rule": finished_plan_row[2],
               "batches": json.loads(finished_plan_row[3]),
               "gray_sample_n": finished_plan_row[4],
               "gray_trip_k": finished_plan_row[5],
               "fuse_reason": finished_plan_row[6]}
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
    # 附入口当前实际生效版本
    actual = {r[0]: r[1] for r in conn.execute(
        "SELECT entry_id, effective_version FROM entries").fetchall()}
    for e in src["entries"]:
        e["actual_version"] = actual.get(e["entry_id"])
    # 附灰度门槛配置与每入口采样账（关闭灰度时为 None）
    if src.get("gray_sample_n") is not None:
        grows = gray.overview(conn, src["plan_id"])
        src["gray"] = {
            "enabled": True,
            "sample_n": src["gray_sample_n"],
            "trip_k": src["gray_trip_k"],
            "fuse_reason": src.get("fuse_reason"),
            "entries": grows,
        }
        for e in src["entries"]:
            e["gray"] = grows.get(e["entry_id"])
    else:
        src["gray"] = None
    return src
