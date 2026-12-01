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
-- gray_sample_n / gray_trip_k 为可选灰度门槛：
--   两者均为 NULL 时关闭灰度，发布行为与原版完全一致；
--   gray_sample_n=N：每个实际切换入口独立采集切换后前 N 次有效判重；
--   gray_trip_k=K  ：样本中“新版拦截而发布前规则会接纳”累计达 K 即触线熔断。
-- fuse_reason 记录计划进入 ROLLING_BACK 的原因（gray_trip / manual）。
CREATE TABLE IF NOT EXISTS plans (
    plan_id        TEXT PRIMARY KEY,
    state          TEXT NOT NULL,            -- RUNNING/PAUSED/ROLLING_BACK/DONE/ROLLED_BACK
    target_rule    TEXT NOT NULL,
    batches_json   TEXT NOT NULL,            -- [["e1","e2"],["e3"]] 按顺序推进
    gray_sample_n  INTEGER,                  -- 灰度样本数 N；NULL=关闭
    gray_trip_k    INTEGER,                  -- 灰度触线次数 K；NULL=关闭
    fuse_reason    TEXT,                     -- gray_trip / manual
    created_at     REAL NOT NULL,
    updated_at     REAL NOT NULL
);

-- 计划内每个入口的状态
CREATE TABLE IF NOT EXISTS plan_entries (
    plan_id       TEXT NOT NULL,
    entry_id      TEXT NOT NULL,
    batch_idx     INTEGER NOT NULL,
    ordinal       INTEGER NOT NULL,        -- 批内顺序
    base_version  TEXT NOT NULL,           -- 发布前该入口实际生效版本（回退/对照目标）
    state         TEXT NOT NULL,           -- PENDING/SWITCHING/SWITCHED/RESTORING/RESTORED/SKIPPED
    PRIMARY KEY (plan_id, entry_id)
);
CREATE INDEX IF NOT EXISTS idx_plan_entries_lookup
    ON plan_entries (plan_id, state);

-- 灰度采样账：每个计划 × 每个入口一行，建计划时即落库，
-- 样本数/触线数/采样边界在发布器与入口重启后依然有效。
-- samples：切换后已采集的有效判重次数（接纳与拦截均计入，重复消息也计一次）；
-- hits   ：同一判重前窗口内，按 base_version 对照会接纳、而实际 target 判重拦截的次数；
-- tripped：hits 达到 gray_trip_k 的持久标记（熔断决定由 coordinator.tick 作出）。
CREATE TABLE IF NOT EXISTS gray_samples (
    plan_id      TEXT NOT NULL,
    entry_id     TEXT NOT NULL,
    base_version TEXT NOT NULL,
    target_rule  TEXT NOT NULL,
    samples      INTEGER NOT NULL DEFAULT 0,
    hits         INTEGER NOT NULL DEFAULT 0,
    tripped      INTEGER NOT NULL DEFAULT 0,
    updated_at   REAL NOT NULL,
    PRIMARY KEY (plan_id, entry_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_gray_samples_trip
    ON gray_samples (plan_id, tripped);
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
    """对旧版本库做 additive 列迁移（新库的 SCHEMA 已含这些列）。"""
    plan_cols = {r[1] for r in conn.execute("PRAGMA table_info(plans)")}
    if "gray_sample_n" not in plan_cols:
        conn.execute("ALTER TABLE plans ADD COLUMN gray_sample_n INTEGER")
    if "gray_trip_k" not in plan_cols:
        conn.execute("ALTER TABLE plans ADD COLUMN gray_trip_k INTEGER")
    if "fuse_reason" not in plan_cols:
        conn.execute("ALTER TABLE plans ADD COLUMN fuse_reason TEXT")


def init_db(conn: sqlite3.Connection) -> None:
    # executescript 会先提交当前事务并自行管理事务，不再外包 BEGIN
    conn.executescript(SCHEMA)
    _migrate(conn)
