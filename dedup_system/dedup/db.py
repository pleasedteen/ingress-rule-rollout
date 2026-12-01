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
    last_heartbeat    REAL NOT NULL,
    applied_task_id   INTEGER NOT NULL DEFAULT 0
);

-- 入口任务台账：每次切换/恢复都是一条有序、幂等的任务。
-- 入口进程只执行 PENDING 且编号大于 applied_task_id 的任务；
-- 重启后从台账续跑，编号即全局操作序，天然防旧任务覆盖新版本。
CREATE TABLE IF NOT EXISTS entry_tasks (
    task_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    entry_id     TEXT NOT NULL,
    plan_id      TEXT NOT NULL,
    kind         TEXT NOT NULL,          -- SWITCH / RESTORE
    want_version TEXT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'PENDING'  -- PENDING / DONE / STALE
);
CREATE INDEX IF NOT EXISTS idx_entry_tasks_pending
    ON entry_tasks (entry_id, status, task_id);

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

-- 发布计划（允许多个非终态计划并行，但同一入口同一时刻只能被一个计划占用）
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


def _migrate(conn: sqlite3.Connection) -> None:
    """对旧库做最小增量迁移（新库为空操作）。"""
    cols = {r[1] for r in conn.execute("PRAGMA table_info(entries)")}
    if "applied_task_id" not in cols:
        conn.execute(
            "ALTER TABLE entries ADD COLUMN applied_task_id INTEGER NOT NULL"
            " DEFAULT 0"
        )


def init_db(conn: sqlite3.Connection) -> None:
    # executescript 会先提交当前事务并自行管理事务，不再外包 BEGIN
    conn.executescript(SCHEMA)
    _migrate(conn)
