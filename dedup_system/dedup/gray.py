"""灰度门槛：切换后前 N 次有效判重的对照采样与触线记账。

设计要点（对应发布计划的可选灰度门槛）：

- 灰度是**纯观测**：``store.ingest`` 仍按入口当前实际生效规则判重、接纳，
  本模块只在同一事务内追加样本账，不改变接入结果。
- 每个**本次实际切换**的入口在其计划下独立采满 N 次有效判重；接纳与拦截
  都计 1 次样本（重复消息本身也是一次有效判重，只是不落库、不占窗口）。
- 对照口径：对每条接入，取**本次判重之前**的同一滑动窗口下界 ``cutoff``，
  按该入口的发布前规则（``plan_entries.base_version``）走同一个
  ``msg_keys`` 覆盖索引点查；只有“实际新规则拦截、而发布前规则在同一
  窗口内会接纳”的请求计 1 次触线观察（hits）。
- hits 累计达到计划配置的 K 时置 ``tripped=1``（持久标记）；是否熔断、
  何时恢复由 ``coordinator.tick`` 决定，入口进程不参与状态决策。
- 所有账都在 SQLite：发布器/入口重启后样本数、采样边界（计划×入口行、
  N/K 配置、base/target 版本）与触线标记仍然有效。
"""
from __future__ import annotations

import sqlite3
import time
from typing import Any

from .keys import make_dedup_key, parse_attrs

# 与 coordinator 中的状态常量保持一致（此处不导入 coordinator，避免循环导入）
PLAN_RUNNING = "RUNNING"
PLAN_PAUSED = "PAUSED"
ENTRY_SWITCHING = "SWITCHING"


def active_gray_assignment(
    conn: sqlite3.Connection, entry_id: str, effective_version: str
) -> tuple[Any, ...] | None:
    """返回当前这次接入所属的灰度采样分配；不在采样边界内返回 None。

    必须同时满足：

    1. 最近的含该入口的计划配置了灰度 N/K，且计划处于 RUNNING/PAUSED
       （触线熔断进入 ROLLING_BACK、完成 DONE、回退 ROLLED_BACK 后停止采集）；
    2. 该入口在本计划中的任务状态仍是 SWITCHING——即批次已启动、灰度采满
       过闸前的采样区间（过闸后协调器会把它置为 SWITCHED）；
    3. 入口实际生效版本恰好是计划目标规则——真正完成了“本次切换”。
    """
    return conn.execute(
        "SELECT p.plan_id, p.gray_sample_n, p.gray_trip_k,"
        "       pe.base_version, p.target_rule"
        " FROM plans p"
        " JOIN plan_entries pe ON pe.plan_id = p.plan_id"
        " WHERE pe.entry_id = ?"
        "   AND p.gray_sample_n IS NOT NULL"
        "   AND p.state IN (?, ?)"
        "   AND pe.state = ?"
        "   AND p.target_rule = ?"
        " ORDER BY p.created_at DESC, p.plan_id DESC LIMIT 1",
        (entry_id, PLAN_RUNNING, PLAN_PAUSED,
         ENTRY_SWITCHING, effective_version),
    ).fetchone()


def old_rule_would_block(
    conn: sqlite3.Connection,
    entry_id: str,
    base_version: str,
    message: dict[str, Any],
    cutoff: int,
) -> bool:
    """按发布前规则、用判重前同一窗口下界做点查（索引点查，不扫全窗）。"""
    row = conn.execute(
        "SELECT attrs_json FROM rules WHERE version=?", (base_version,)
    ).fetchone()
    if row is None:  # 正常流程中 base_version 一定是已注册规则
        raise RuntimeError(f"gray baseline rule missing: {base_version}")
    base_key = make_dedup_key(parse_attrs(row[0]), message)
    old_dup = conn.execute(
        "SELECT 1 FROM msg_keys WHERE entry_id=? AND version=? AND key=?"
        " AND seq>=? LIMIT 1",
        (entry_id, base_version, base_key, cutoff),
    ).fetchone()
    return old_dup is not None


def record_judgment(
    conn: sqlite3.Connection,
    *,
    entry_id: str,
    effective_version: str,
    message: dict[str, Any],
    cutoff: int,
    new_blocked: bool,
) -> dict[str, Any] | None:
    """在 ``store.ingest`` 的事务内记录一次灰度判重样本。

    返回 None 表示本次接入不属于任何灰度采样边界（未开启灰度或不在采样
    区间）；否则返回本次记账后的统计。调用方无需关心返回值，实际接入
    结果不受影响。
    """
    assignment = active_gray_assignment(conn, entry_id, effective_version)
    if assignment is None:
        return None
    plan_id, sample_n, trip_k, base_version, target_rule = assignment

    # 对照：同一窗口（cutoff 由本次判重前的 MAX(seq) 算出）、发布前规则。
    old_blocked = old_rule_would_block(
        conn, entry_id, base_version, message, cutoff
    )
    hit = bool(new_blocked) and not old_blocked

    grow = conn.execute(
        "SELECT samples, hits, tripped FROM gray_samples"
        " WHERE plan_id=? AND entry_id=?",
        (plan_id, entry_id),
    ).fetchone()
    now = time.time()

    if grow is None:
        # 建计划时已为每个入口预建行；这里仅作防御性兜底。
        samples, hits, tripped_flag = 1, int(hit), int(hit and trip_k <= 1)
        conn.execute(
            "INSERT INTO gray_samples(plan_id, entry_id, base_version,"
            " target_rule, samples, hits, tripped, updated_at)"
            " VALUES(?,?,?,?,1,?,?,?)",
            (plan_id, entry_id, base_version, target_rule,
             hits, tripped_flag, now),
        )
    else:
        samples0, hits0, tripped0 = grow
        if samples0 >= sample_n:
            # 前 N 次已采满：边界闭合，后续判重不再计入。
            return {"plan_id": plan_id, "counted": False, "hit": False,
                    "samples": samples0, "hits": hits0,
                    "tripped": bool(tripped0)}
        samples = samples0 + 1
        hits = hits0 + int(hit)
        tripped_flag = 1 if (tripped0 or hits >= trip_k) else 0
        conn.execute(
            "UPDATE gray_samples SET samples=?, hits=?, tripped=?,"
            " updated_at=? WHERE plan_id=? AND entry_id=?",
            (samples, hits, tripped_flag, now, plan_id, entry_id),
        )

    return {"plan_id": plan_id, "counted": True, "hit": hit,
            "samples": samples, "hits": hits,
            "tripped": bool(tripped_flag)}


def overview(conn: sqlite3.Connection, plan_id: str) -> dict[str, dict[str, Any]]:
    """某计划下各入口的灰度采样账（供状态查询/验证脚本读取）。"""
    rows = conn.execute(
        "SELECT entry_id, base_version, target_rule, samples, hits, tripped"
        " FROM gray_samples WHERE plan_id=? ORDER BY entry_id",
        (plan_id,),
    ).fetchall()
    return {
        r[0]: {"base_version": r[1], "target_rule": r[2],
               "samples": r[3], "hits": r[4], "tripped": bool(r[5])}
        for r in rows
    }
