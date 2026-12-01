"""入口侧存储：注册、按批准备、单条接入（索引点查，不扫历史窗口）。

判重索引按发布批次准备：批次开始后才为该批入口的目标版本分块建键，
进度按 (计划, 入口, 版本) 持久化，重启从断点续做。单条消息只为
“当前生效版本 + 本批次准备目标 + 回退基准版本”至多三个版本维护键，
不枚举 rules，因此单条工作量不随闲置规则版本数增长。
"""
from __future__ import annotations

import json
import sqlite3
import time
from typing import Any

from .keys import make_dedup_key, parse_attrs

# plan_entries 的状态字面量（coordinator 中定义同名常量；
# store 处于更底层，避免与 coordinator 循环导入）
PE_SWITCHING = "SWITCHING"
PE_SWITCHED = "SWITCHED"
PE_RESTORING = "RESTORING"
ACTIVE_PLAN_STATES = ("RUNNING", "PAUSED", "ROLLING_BACK")


# ---------------------------------------------------------------- 入口注册

def register_entry(conn: sqlite3.Connection, entry_id: str,
                   version: str, window_n: int) -> dict[str, Any]:
    """注册入口；已存在则沿用库中登记的实际生效版本（重启场景）。"""
    now = time.time()
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            "SELECT effective_version, window_n FROM entries WHERE entry_id=?",
            (entry_id,),
        ).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO entries(entry_id, effective_version, window_n,"
                " started_at, last_heartbeat) VALUES(?,?,?,?,?)",
                (entry_id, version, window_n, now, now),
            )
            effective = version
        else:
            effective, window_n = row
            conn.execute(
                "UPDATE entries SET last_heartbeat=? WHERE entry_id=?",
                (now, entry_id),
            )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return {"entry_id": entry_id, "effective_version": effective,
            "window_n": window_n}


def heartbeat(conn: sqlite3.Connection, entry_id: str) -> None:
    conn.execute("UPDATE entries SET last_heartbeat=? WHERE entry_id=?",
                 (time.time(), entry_id))


def effective_version(conn: sqlite3.Connection, entry_id: str) -> str | None:
    row = conn.execute(
        "SELECT effective_version FROM entries WHERE entry_id=?", (entry_id,)
    ).fetchone()
    return row[0] if row else None


def list_entries(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT entry_id, effective_version, window_n, started_at,"
        " last_heartbeat FROM entries ORDER BY entry_id"
    ).fetchall()
    return [
        {"entry_id": r[0], "effective_version": r[1], "window_n": r[2],
         "started_at": r[3], "last_heartbeat": r[4]}
        for r in rows
    ]


def all_rule_versions(conn: sqlite3.Connection) -> list[tuple[str, list[str]]]:
    rows = conn.execute(
        "SELECT version, attrs_json FROM rules ORDER BY created_at, version"
    ).fetchall()
    return [(v, parse_attrs(a)) for v, a in rows]


# ---------------------------------------------------------------- 历史回填

def backfill_once(conn: sqlite3.Connection, entry_id: str, version: str,
                  chunk: int = 500) -> tuple[bool, int]:
    """为历史消息补齐某个规则版本的判重键，每次最多 chunk 条。

    返回 (是否全部完成, 本次处理条数)。分块短事务，不阻塞接入，
    也不会一次性扫描/写入整个历史窗口。
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            "SELECT last_seq, done FROM backfill WHERE entry_id=? AND version=?",
            (entry_id, version),
        ).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO backfill(entry_id, version, last_seq, done)"
                " VALUES(?,?,0,0)", (entry_id, version),
            )
            last_seq, done = 0, False
        else:
            last_seq, done = row
        processed = 0
        if not done:
            attrs = parse_attrs(conn.execute(
                "SELECT attrs_json FROM rules WHERE version=?", (version,)
            ).fetchone()[0])
            msgs = conn.execute(
                "SELECT seq, payload FROM accepted_msgs"
                " WHERE entry_id=? AND seq>? ORDER BY seq LIMIT ?",
                (entry_id, last_seq, chunk),
            ).fetchall()
            for seq, payload in msgs:
                key = make_dedup_key(attrs, json.loads(payload))
                conn.execute(
                    "INSERT OR IGNORE INTO msg_keys(entry_id, version, key, seq)"
                    " VALUES(?,?,?,?)", (entry_id, version, key, seq),
                )
                last_seq = seq
                processed += 1
            finished = len(msgs) < chunk
            conn.execute(
                "UPDATE backfill SET last_seq=?, done=? WHERE entry_id=? AND version=?",
                (last_seq, 1 if finished else 0, entry_id, version),
            )
        else:
            finished = True
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return finished, processed


def backfill_ready(conn: sqlite3.Connection, entry_id: str,
                   version: str) -> bool:
    row = conn.execute(
        "SELECT done FROM backfill WHERE entry_id=? AND version=?",
        (entry_id, version),
    ).fetchone()
    return bool(row and row[0])


# ---------------------------------------------------------------- 按批准备

def start_batch_prep(conn: sqlite3.Connection, plan_id: str, entry_id: str,
                     version: str, batch_idx: int) -> None:
    """批次开始时建立该 计划×入口×目标版本 的准备游标（幂等）。

    只在协调器把该入口的 plan_entries 置为 SWITCHING 的同一事务里调用；
    plan_id 每次发布唯一，正常情况下行不存在；INSERT OR IGNORE 保证
    重复 tick 不会把已推进的游标清零。
    """
    now = time.time()
    conn.execute(
        "INSERT OR IGNORE INTO index_prep(plan_id, entry_id, version,"
        " batch_idx, last_seq, done, created_at, updated_at)"
        " VALUES(?,?,?,?,0,0,?,?)",
        (plan_id, entry_id, version, batch_idx, now, now),
    )


def prepare_chunk(conn: sqlite3.Connection, plan_id: str, entry_id: str,
                  version: str, chunk: int = 200,
                  batch_idx: int = 0) -> tuple[bool, int]:
    """按批准备的一个分块：为历史消息补齐某个批次目标版本的判重键。

    游标持久化在 index_prep，每次最多处理 chunk 条、独立短事务，
    不一次性扫描/写入整个窗口；进程重启后从 last_seq 续跑。
    返回 (是否全部完成, 本次处理条数)。
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            "SELECT last_seq, done FROM index_prep"
            " WHERE plan_id=? AND entry_id=? AND version=?",
            (plan_id, entry_id, version),
        ).fetchone()
        if row is None:
            # 防御：协调器应在批次开始时建行；缺失则就地建游标
            now = time.time()
            conn.execute(
                "INSERT INTO index_prep(plan_id, entry_id, version,"
                " batch_idx, last_seq, done, created_at, updated_at)"
                " VALUES(?,?,?,?,0,0,?,?)",
                (plan_id, entry_id, version, batch_idx, now, now),
            )
            last_seq, done = 0, False
        else:
            last_seq, done = row
        processed = 0
        finished = bool(done)
        if not done:
            attrs = parse_attrs(conn.execute(
                "SELECT attrs_json FROM rules WHERE version=?", (version,)
            ).fetchone()[0])
            msgs = conn.execute(
                "SELECT seq, payload FROM accepted_msgs"
                " WHERE entry_id=? AND seq>? ORDER BY seq LIMIT ?",
                (entry_id, last_seq, chunk),
            ).fetchall()
            for seq, payload in msgs:
                key = make_dedup_key(attrs, json.loads(payload))
                conn.execute(
                    "INSERT OR IGNORE INTO msg_keys(entry_id, version, key, seq)"
                    " VALUES(?,?,?,?)", (entry_id, version, key, seq),
                )
                last_seq = seq
                processed += 1
            finished = len(msgs) < chunk
            conn.execute(
                "UPDATE index_prep SET last_seq=?, done=?, batch_idx=?,"
                " updated_at=? WHERE plan_id=? AND entry_id=? AND version=?",
                (last_seq, 1 if finished else 0, batch_idx, time.time(),
                 plan_id, entry_id, version),
            )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return finished, processed


def prepare_ready(conn: sqlite3.Connection, plan_id: str, entry_id: str,
                  version: str) -> bool:
    row = conn.execute(
        "SELECT done FROM index_prep WHERE plan_id=? AND entry_id=? AND"
        " version=?",
        (plan_id, entry_id, version),
    ).fetchone()
    return bool(row and row[0])


def prep_progress(conn: sqlite3.Connection,
                   plan_id: str) -> dict[str, dict[str, Any]]:
    """某计划下各入口的批次准备游标（供 status 可读输出）。"""
    rows = conn.execute(
        "SELECT entry_id, version, batch_idx, last_seq, done"
        " FROM index_prep WHERE plan_id=?", (plan_id,),
    ).fetchall()
    return {
        r[0]: {"version": r[1], "batch_idx": r[2], "last_seq": r[3],
               "done": bool(r[4])}
        for r in rows
    }


# ---------------------------------------------------------------- 单条接入

def ingest_key_versions(conn: sqlite3.Connection,
                        entry_id: str) -> list[str]:
    """返回本条消息需要写判重键的版本集合（去重后至多 3 个）。

    版本集合完全由入口当前状态与发布计划的点查决定，不枚举 rules 表，
    因此闲置规则版本积累多少都不增加单条消息的处理量：

    1. 入口当前生效版本（判重本身使用，必选）；
    2. 本入口所在批次已经开始准备（SWITCHING/SWITCHED/RESTORING）的
       计划目标版本——准备期新接纳的消息也要立刻有目标键，切换后首条
       消息即可按新规则对完整窗口判重；
    3. 计划快照的发布前 base_version（回退目标）——升级期间（含计划
       DONE 后、回退前）接纳的消息也要有发布前规则的键，回退后首条
       消息即可按发布前规则对完整窗口判重。
    """
    row = conn.execute(
        "SELECT effective_version FROM entries WHERE entry_id=?",
        (entry_id,),
    ).fetchone()
    if row is None:
        raise ValueError(f"unknown entry: {entry_id}")
    versions: list[str] = [row[0]]

    pr = conn.execute(
        "SELECT p.target_rule, pe.base_version, pe.state"
        " FROM plan_entries pe JOIN plans p ON p.plan_id=pe.plan_id"
        " WHERE pe.entry_id=? AND p.state IN (?, ?, ?)"
        " ORDER BY p.created_at DESC LIMIT 1",
        (entry_id, *ACTIVE_PLAN_STATES),
    ).fetchone()
    if pr is not None:
        target, base, estate = pr
        if estate in (PE_SWITCHING, PE_SWITCHED, PE_RESTORING) \
                and target not in versions:
            versions.append(target)
        if base and base not in versions:
            versions.append(base)
    else:
        # 没有非终态计划时，看最近一个 DONE 计划：DONE 到回退受理之间
        # 入口仍跑目标版本，这段时间接纳的消息仍需为发布前版本留键。
        done_row = conn.execute(
            "SELECT pe.base_version FROM plan_entries pe"
            " JOIN plans p ON p.plan_id=pe.plan_id"
            " WHERE pe.entry_id=? AND p.state='DONE' AND pe.state=?"
            " ORDER BY p.updated_at DESC, p.created_at DESC LIMIT 1",
            (entry_id, PE_SWITCHED),
        ).fetchone()
        if done_row is not None and done_row[0] \
                and done_row[0] not in versions:
            versions.append(done_row[0])

    out: list[str] = []
    seen: set[str] = set()
    for ver in versions:
        if ver and ver not in seen:
            seen.add(ver)
            out.append(ver)
    return out[:3]


def ingest(conn: sqlite3.Connection, entry_id: str, message: dict,
           window_n: int) -> dict[str, Any]:
    """按入口当前生效规则判重并接纳。

    - 判重走 msg_keys 覆盖索引点查，配合 seq 下界只看窗口内消息；
    - 重复消息直接返回，不写库、不占用窗口；
    - 接纳消息时只为至多三个相关版本（生效 / 批次准备目标 / 回退基准）
      预计算键，版本集合由计划状态点查得到，与闲置规则数无关；
    - 滑动窗口淘汰最老消息（消息与键按同一 seq 下界删除）。
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        entry = conn.execute(
            "SELECT effective_version, window_n FROM entries WHERE entry_id=?",
            (entry_id,),
        ).fetchone()
        if entry is None:
            raise ValueError(f"unknown entry: {entry_id}")
        version, win_n = entry
        if win_n != window_n:
            window_n = win_n
        attrs_json = conn.execute(
            "SELECT attrs_json FROM rules WHERE version=?", (version,)
        ).fetchone()[0]
        key = make_dedup_key(parse_attrs(attrs_json), message)

        max_seq = conn.execute(
            "SELECT COALESCE(MAX(seq),0) FROM accepted_msgs WHERE entry_id=?",
            (entry_id,),
        ).fetchone()[0]
        cutoff = max_seq - window_n + 1  # 窗口内最小 seq

        dup = conn.execute(
            "SELECT 1 FROM msg_keys WHERE entry_id=? AND version=? AND key=?"
            " AND seq>=? LIMIT 1",
            (entry_id, version, key, cutoff),
        ).fetchone()
        if dup is not None:
            conn.execute("COMMIT")
            return {"accepted": False, "duplicate": True,
                    "version": version, "dedup_key": key}

        seq = max_seq + 1
        conn.execute(
            "INSERT INTO accepted_msgs(entry_id, seq, payload, accepted_at)"
            " VALUES(?,?,?,?)",
            (entry_id, seq, json.dumps(message, ensure_ascii=False),
             time.time()),
        )
        # 仅维护本消息在批次准备/切换/回退链路中真正需要的版本键，
        # 最多 3 个；历史消息的目标键由批次分块准备补齐。
        versions = ingest_key_versions(conn, entry_id)
        placeholders = ",".join("?" for _ in versions)
        attr_rows = conn.execute(
            f"SELECT version, attrs_json FROM rules"
            f" WHERE version IN ({placeholders})",
            versions,
        ).fetchall()
        attrs_by_version = {v: parse_attrs(a) for v, a in attr_rows}
        for ver in versions:
            ver_attrs = attrs_by_version.get(ver)
            if ver_attrs is None:
                continue
            ver_key = make_dedup_key(ver_attrs, message)
            conn.execute(
                "INSERT OR IGNORE INTO msg_keys(entry_id, version, key, seq)"
                " VALUES(?,?,?,?)", (entry_id, ver, ver_key, seq),
            )
        # 滑动窗口淘汰：新消息进入后窗口下界
        evict_before = seq - window_n + 1
        conn.execute(
            "DELETE FROM accepted_msgs WHERE entry_id=? AND seq<?",
            (entry_id, evict_before),
        )
        conn.execute(
            "DELETE FROM msg_keys WHERE entry_id=? AND seq<?",
            (entry_id, evict_before),
        )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return {"accepted": True, "duplicate": False,
            "version": version, "dedup_key": key}


def window_size(conn: sqlite3.Connection, entry_id: str) -> int:
    return conn.execute(
        "SELECT COUNT(*) FROM accepted_msgs WHERE entry_id=?", (entry_id,)
    ).fetchone()[0]


def explain_uses_index(conn: sqlite3.Connection) -> bool:
    """供测试断言：判重点查必须走索引而非全表扫描。"""
    plan = conn.execute(
        "EXPLAIN QUERY PLAN SELECT 1 FROM msg_keys"
        " WHERE entry_id=? AND version=? AND key=? AND seq>=? LIMIT 1",
        ("e", "v", "k", 0),
    ).fetchall()
    return all("SCAN" not in p[3] or "COVERING" in p[3].upper() for p in plan)
