"""入口侧存储：注册、回填、单条接入（索引点查，不扫历史窗口）。"""
from __future__ import annotations

import json
import sqlite3
import time
from typing import Any

from . import accounting as acct
from .keys import make_dedup_key, parse_attrs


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
            # 首次注册：在同一事务开立基线段；重启（row 已存在）不动历史段
            acct.open_initial_segment(conn, entry_id, version, now)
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


# ---------------------------------------------------------------- 单条接入

def ingest(conn: sqlite3.Connection, entry_id: str, message: dict,
           window_n: int) -> dict[str, Any]:
    """按入口当前生效规则判重并接纳。

    - 判重走 msg_keys 覆盖索引点查，配合 seq 下界只看窗口内消息；
    - 重复消息直接返回，不写库、不占用窗口；
    - 接纳消息时为所有已知规则版本预计算键，并按窗口淘汰最老消息。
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
        # 阶段边界与计数取自同一份已提交视图：段 ID 在本事务内解析，
        # 与 effective_version 的读取原子一致
        segment_id = acct.active_segment_id(conn, entry_id)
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
            # 重投/重复：只记判重数，不落库、不占窗口
            acct.bump_duplicate(conn, segment_id)
            conn.execute("COMMIT")
            return {"accepted": False, "duplicate": True,
                    "version": version, "dedup_key": key,
                    "segment_id": segment_id}

        seq = max_seq + 1
        conn.execute(
            "INSERT INTO accepted_msgs(entry_id, seq, payload, accepted_at)"
            " VALUES(?,?,?,?)",
            (entry_id, seq, json.dumps(message, ensure_ascii=False),
             time.time()),
        )
        # 为所有已知规则版本预计算键，保证后续切换/回退后历史仍可判重
        for ver, ver_attrs in all_rule_versions(conn):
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
        # 接纳计数：与消息落库、窗口淘汰同一事务提交
        acct.bump_accepted(conn, segment_id)
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return {"accepted": True, "duplicate": False,
            "version": version, "dedup_key": key,
            "segment_id": segment_id}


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
