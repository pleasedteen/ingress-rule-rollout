"""SQLite 连接与建表（WAL，发布器/入口/CLI 可同时打开同一个库）。"""
from __future__ import annotations

import sqlite3
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- 规则版本：attrs_json 是参与去重键的属性名有序列表
CREATE TABLE IF NOT EXISTS rules (
    version    TEXT PRIMARY KEY,
    attrs_json TEXT NOT NULL,
    created_at REAL NOT NULL
);

-- 入口注册表。effective_version 是入口当前实际生效的规则版本
CREATE TABLE IF NOT EXISTS entries (
    entry_id          TEXT PRIMARY KEY,
    effective_version TEXT NOT NULL,
    window_n          INTEGER NOT NULL,
    started_at        REAL NOT NULL,
    last_heartbeat    REAL NOT NULL
);

-- 已接纳消息（仅接纳才落库；重复消息不占用窗口、不落库）
CREATE TABLE IF NOT EXISTS accepted_msgs (
    entry_id    TEXT NOT NULL,
    seq         INTEGER NOT NULL,
    payload     TEXT NOT NULL,
    accepted_at REAL NOT NULL,
    PRIMARY KEY (entry_id, seq)
);

-- 判重键索引：消息接入时为“所有已知规则版本”预计算一行，
-- 历史消息由分块回填补齐。主键即覆盖索引，判重是点查，不扫窗口。
CREATE TABLE IF NOT EXISTS msg_keys (
    entry_id TEXT NOT NULL,
    version  TEXT NOT NULL,
    key      TEXT NOT NULL,
    seq      INTEGER NOT NULL,
    PRIMARY KEY (entry_id, version, key, seq)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_msg_keys_lookup
    ON msg_keys (entry_id, version, key);
CREATE INDEX IF NOT EXISTS idx_msg_keys_evict
    ON msg_keys (entry_id, seq);

-- 每个 入口×规则版本 的回填进度
CREATE TABLE IF NOT EXISTS backfill (
    entry_id    TEXT NOT NULL,
    version     TEXT NOT NULL,
    last_seq    INTEGER NOT NULL DEFAULT 0,
    done        INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (entry_id, version)
);

-- 发布计划（同一时间只允许一个非终态计划）
CREATE TABLE IF NOT EXISTS plans (
    plan_id      TEXT PRIMARY KEY,
    state        TEXT NOT NULL,            -- RUNNING/PAUSED/ROLLING_BACK/DONE/ROLLED_BACK
    target_rule  TEXT NOT NULL,
    batches_json TEXT NOT NULL,            -- [["e1","e2"],["e3"]] 按顺序推进
    created_at   REAL NOT NULL,
    updated_at   REAL NOT NULL
);

-- 计划内每个入口的状态
CREATE TABLE IF NOT EXISTS plan_entries (
    plan_id       TEXT NOT NULL,
    entry_id      TEXT NOT NULL,
    batch_idx     INTEGER NOT NULL,
    ordinal       INTEGER NOT NULL,        -- 批内顺序
    base_version  TEXT NOT NULL,           -- 发布前该入口实际生效版本（回退目标）
    state         TEXT NOT NULL,           -- PENDING/SWITCHING/SWITCHED/RESTORING/RESTORED/SKIPPED
    PRIMARY KEY (plan_id, entry_id)
);
CREATE INDEX IF NOT EXISTS idx_plan_entries_lookup
    ON plan_entries (plan_id, state);

-- 入口阶段段（segment）：入口每次“实际生效版本变更”结清上一段、另开新段。
-- 回退到同一旧版本也另起一行；接纳数/判重数直接累计在段行上，
-- 因此统计存储只随实际变更次数（阶段规模）增长，与投递量无关。
CREATE TABLE IF NOT EXISTS entry_phase_segments (
    segment_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    entry_id        TEXT NOT NULL,
    plan_id         TEXT,                   -- NULL：不归属任何计划的基线段
    phase_kind      TEXT NOT NULL,          -- BASELINE/SWITCH/ROLLBACK
    rule_version    TEXT NOT NULL,          -- 该段期间入口实际生效的规则版本
    started_at      REAL NOT NULL,
    ended_at        REAL,                   -- NULL=未结清；下一次实际变更时结清
    accepted_count  INTEGER NOT NULL DEFAULT 0,
    duplicate_count INTEGER NOT NULL DEFAULT 0
);
-- 每个入口任意时刻至多一个未结清段（部分索引，记账时点查）
CREATE INDEX IF NOT EXISTS idx_segments_open
    ON entry_phase_segments (entry_id, segment_id) WHERE ended_at IS NULL;
-- 按计划编号查旧账：只读该计划的段，开销只随该计划阶段规模变化
CREATE INDEX IF NOT EXISTS idx_segments_plan
    ON entry_phase_segments (plan_id, entry_id, segment_id);
"""


def connect(db_path: str | Path) -> sqlite3.Connection:
    """打开库连接。多进程共用，WAL + busy timeout。"""
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(path), timeout=30.0, isolation_level=None, check_same_thread=False
    )
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    # executescript 会先提交当前事务并自行管理事务，不再外包 BEGIN
    conn.executescript(SCHEMA)
