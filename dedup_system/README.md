# 本地消息判重系统

纯 Python 3（仅标准库）实现的本地消息判重系统：一个**发布器**和多个可独立
启停的**消息入口**，共享一个 SQLite 库持久化规则、发布计划和各入口的接纳
历史。上游重试的重复投递、不同来源使用相同标识的场景都由"规则版本化的
去重键"处理；规则发布支持分批、暂停/恢复、回退，且发布器和入口分别重启
后未完成的操作可以继续。

## 目录结构

```
dedup/
  db.py          # SQLite 连接（WAL）与建表
  keys.py        # 去重键构造（规则属性有序拼接，缺属性用哨兵）
  store.py       # 入口存储：注册、分块回填、单条接入（索引点查）、窗口淘汰、段内计数
  accounting.py  # 分阶段记账：实际版本变更另起一段，段内累计接纳/判重，按计划查旧账
  coordinator.py # 发布状态机：计划/批次/暂停/恢复/回退，幂等 tick
  entry.py       # 入口进程：HTTP /ingest + 任务循环（回填、实际切换/恢复）
  publisher.py   # 发布器进程：循环 tick，无状态，可随时重启
  cli.py         # 运维 CLI（短命命令）
tests/
  fixtures/messages.json   # 本地消息夹具（重试、多来源同标识）
  e2e_test.py               # 端到端测试（67 项断言）
  accounting_test.py        # 分阶段记账端到端测试（62 项断言，含预期/实际核对表）
scripts/
  start_all.sh / stop_all.sh / run_tests.sh
```

## 快速开始

需要 Python 3.10+（只用标准库，无第三方依赖）。

```bash
# 1) 拉起 1 个发布器 + 4 个入口（e1..e4，端口 18080..18083）
./scripts/start_all.sh

# 2) 发消息（消息体：{"id": ..., "attrs": {属性名: 字符串}}）
curl -s -X POST http://127.0.0.1:18080/ingest \
  -H 'Content-Type: application/json' \
  -d '{"id":"m1","attrs":{"source":"kafka-a","biz_id":"order-1"}}'
# -> {"accepted": true, "duplicate": false, "version": "v1", "dedup_key": ...}

# 重试同一条
curl -s -X POST http://127.0.0.1:18080/ingest \
  -H 'Content-Type: application/json' \
  -d '{"id":"m1","attrs":{"source":"kafka-a","biz_id":"order-1"}}'
# -> {"accepted": false, "duplicate": true, "version": "v1", ...}

# 3) 一条测试命令（约 20 秒，要求 80 秒内完成；共 129 项断言）
./scripts/run_tests.sh

# 4) 停止
./scripts/stop_all.sh
```

## 运维操作（CLI）

```bash
DB=runtime/state.db

# 规则：版本 -> 共同组成去重键的属性名列表
python3 -m dedup.cli --db $DB add-rule --version v2 --attrs biz_id
python3 -m dedup.cli --db $DB list-rules

# 发布计划：批次文件是入口 ID 的列表的列表，严格按顺序推进
echo '[["e1"],["e2","e3"],["e4"]]' > /tmp/batches.json
python3 -m dedup.cli --db $DB create-plan --rule v2 --batches /tmp/batches.json

python3 -m dedup.cli --db $DB pause      # 暂停确认：已开始批次可收尾，不开始新批次
python3 -m dedup.cli --db $DB resume     # 恢复后按原顺序推进
python3 -m dedup.cli --db $DB rollback   # 暂停后或发布完成后都可回退
python3 -m dedup.cli --db $DB status     # 各入口实际生效版本 + 发布进度
```

`status` 输出每个入口的 `effective_version`（实际生效版本）以及计划内每个
入口的状态：`PENDING / SWITCHING / SWITCHED / RESTORING / RESTORED`。

### 灰度出问题后按计划编号查账

```bash
# 列出全部计划编号（含已 DONE / ROLLED_BACK 的历史计划）
python3 -m dedup.cli --db $DB list-plans

# 按计划编号查各入口“实际启用新规则 / 实际回退”两段的接纳数与判重数
python3 -m dedup.cli --db $DB ledger --plan plan-xxxxxxxxxxxx
python3 -m dedup.cli --db $DB ledger --plan plan-xxxxxxxxxxxx --json   # 机读

# 查单个入口的全量阶段段（含不归属计划的 BASELINE 基线段）
python3 -m dedup.cli --db $DB entry-ledger --entry e1
```

## 关键语义与设计

**判重与窗口。** 每个入口只与自己最近 N 条**已接纳**消息比较；重复消息
直接返回、不落库、不占窗口。接入返回 `accepted` 与实际使用的 `version`。
消息接入时会为**所有已知规则版本**预计算去重键（写入 `msg_keys`），因此
切换规则后历史消息立即可判；窗口淘汰按 seq 滑动，被淘汰消息再投递会被
重新接纳（自然淘汰）。

**不扫描历史窗口。** `msg_keys` 是 `(entry_id, version, key, seq)` 的
WITHOUT ROWID 覆盖索引，判重是带 seq 下界的索引点查（测试用 EXPLAIN
断言无全表 SCAN）。切换/回退只是 `entries` 单行更新。历史回填按分块短
事务进行（默认每块 200 条），准备切换期间入口始终按当前实际规则接入。

**分批门控。** 状态机只在前一批所有入口 `SWITCHED` 后才把下一批置为
`SWITCHING`；入口回填完成后实际更新生效版本，发布器下一轮 tick 核对
确认。暂停后已开始的批次允许收尾，新批次永不开始；恢复后按原顺序推进。

**回退。** 创建计划时快照每个入口发布前的实际版本（`base_version`）。
暂停后或发布 DONE 后都可受理回退；若还有批次正在收尾，先等其全部实际
启用新规则，再把本次发布中**所有实际切换过**的入口恢复到各自的
`base_version`，剩余批次保持 `PENDING`。所有目标入口实际恢复后计划才是
`ROLLED_BACK`。升级期间接纳的消息不回滚，继续参与回退后的判重，直到被
窗口自然淘汰。

**故障恢复。** 全部状态在 SQLite（WAL）：
- 发布器无状态，重启后继续跑幂等 `tick`；
- 入口重启时沿用库中登记的生效版本，回填进度按 `(入口, 规则版本)`
  持久化、从断点续跑；
- 入口进程不在时，同一套 `store.ingest` 逻辑仍可直接对库接入
  （测试中的 `direct_ingest` 通道）。

**分阶段记账（灰度对账）。** `entry_phase_segments` 为每个入口维护阶段段：
入口**每次实际生效版本变更**就在同一事务里结清上一段、另开新段
（`accounting.apply_effective_version`），回退到同一旧版本也另起一段；
每段在该入口下一次实际变更时结清（`ended_at` 置位）。

- **按计划编号查旧账。** 段开启时按当时实际阶段（`SWITCHING`/`RESTORING`）
  记录 `plan_id` 与 `phase_kind`（SWITCH/ROLLBACK）和实际规则版本；
  计划结束后段行保留，后续有新计划也能 `ledger --plan <旧计划>` 查旧账，
  查询只走 `idx_segments_plan` 索引区间，开销只随该计划的阶段规模变化。
- **掉线/未确认仍记账。** 记账只认入口的实际版本与当时的实际阶段，
  发布器 kill 或尚未 tick 确认（`plan_entries` 状态未推进）都不影响：
  入口一旦实际切换，接入即计入对应 SWITCH 段。
- **同一份已提交视图。** 段 ID 解析、判重、计数都在 `store.ingest` 的
  同一个 `BEGIN IMMEDIATE` 事务内；并发接入串行提交，阶段边界与
  接纳/判重两项计数不会出现中间态或丢失。
- **重启与出窗不改历史。** 入口重启、消息滑出窗口都不修改任何已结清段；
  重投只累加当前段的判重数，不写消息、不占接纳窗口。
- **存储不随投递量增长。** 两个计数器直接累计在段行上，段数只随实际
  版本变更次数（阶段规模）增长，与消息量无关（测试用 60 次投递断言
  段行数零增长，并用 EXPLAIN 断言按计划查账无全表 SCAN）。

**测试夹具。** `tests/fixtures/messages.json` 包含完全相同的重试消息和
"不同来源、相同 biz_id"的消息：v1（`source,biz_id`）下后者接纳，
v2（`biz_id`）下后者判重。

## 测试覆盖（run_tests.sh 共 129 项断言，约 20 秒，80 秒内完成）

### e2e_test.py（67 项）

1. 基础判重：重试拦截、多来源同标识、重复不占窗口、夹具回放
2. 跨批发布：批次门控（状态轨迹采样断言）、切换顺序、规则生效后行为
3. 暂停时回退：未开始批次不动、实际切换入口恢复发布前版本
4. 暂停 -> 恢复：按原顺序继续，门控不变
5. 发布完成后回退：DONE 可回退、全部 RESTORED、不可重复回退
6. 收尾中回退：先等批次实际启用新规则，再统一恢复（含入口重启续跑）
7. 故障恢复：发布器 kill/重启、入口 kill/重启、停用期间接入
8. 滑动窗口自然淘汰、EXPLAIN 验证覆盖索引点查
9. CLI 状态查询可读性

### accounting_test.py（62 项，含预期 vs 实际核对表）

1. 基线段接纳/判重累计，重投只增判重不占窗口
2. 按计划编号核对各入口 SWITCH 段计数，实际切换即结清基线段
3. 回退到同一旧版本另起 ROLLBACK 段，段序列与版本可追溯
4. 消息出窗、入口重启不改任何已结清段；重启不新增段
5. 发布器掉线期间按判重当时实际阶段记账，重启后不重写
6. 后续新计划后旧账仍可查（ledger / list-plans / entry-ledger，含 JSON）
7. 并发 20 条接入：同一段内计数无丢失无超计（4 接纳 / 16 判重）
8. 60 次投递段行数零增长；按计划查账 EXPLAIN 无全表 SCAN；
   任意入口至多一个未结清段
