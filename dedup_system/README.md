# 本地消息判重系统

纯 Python 3（仅标准库）实现的本地消息判重系统：一个**发布器**和多个可独立
启停的**消息入口**，共享一个 SQLite 库持久化规则、发布计划和各入口的接纳
历史。上游重试的重复投递、不同来源使用相同标识的场景都由"规则版本化的
去重键"处理；规则发布支持分批、暂停/恢复、回退，且发布器和入口分别重启
后未完成的操作可以继续。**入口互不重叠的多个发布计划可以并行推进**；
切换/恢复以全局有序的任务台账落地，编号围栏保证迟到的旧任务不能覆盖
后续操作已生效的版本。

## 目录结构

```
dedup/
  db.py          # SQLite 连接（WAL）与建表
  keys.py        # 去重键构造（规则属性有序拼接，缺属性用哨兵）
  store.py       # 入口存储：注册、分块回填、单条接入（索引点查）、窗口淘汰
  coordinator.py # 并行计划状态机：占用冲突、批次门控、暂停/恢复/回退，幂等 tick
  entry.py       # 入口进程：HTTP /ingest + 任务台账循环（回填、编号围栏切换/恢复）
  publisher.py   # 发布器进程：循环 tick 所有在途计划，无状态，可随时重启
  cli.py         # 运维 CLI（短命命令，按 --plan 操作指定计划）
tests/
  fixtures/messages.json     # 本地消息夹具（重试、多来源同标识）
  e2e_test.py                # 端到端测试（67 项断言）
  parallel_e2e_test.py       # 并行/重启/回退冲突/围栏测试（62 项断言）
scripts/
  start_all.sh / stop_all.sh / run_tests.sh / run_parallel_tests.sh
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

# 3) 一条测试命令（约 15 秒，要求 80 秒内完成）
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
# 输出里带 plan_id；入口不重叠的计划可再建一个并行跑
echo '[["e5"],["e6"]]' > /tmp/batches2.json
python3 -m dedup.cli --db $DB create-plan --rule v3 --batches /tmp/batches2.json

python3 -m dedup.cli --db $DB list-plans                 # 查看全部计划（含并行在途）
python3 -m dedup.cli --db $DB pause  --plan <plan_id>   # 按计划暂停：已开始批次可收尾
python3 -m dedup.cli --db $DB resume --plan <plan_id>   # 恢复后按原顺序推进
python3 -m dedup.cli --db $DB rollback --plan <plan_id> # 回退本计划实际切换过的入口
python3 -m dedup.cli --db $DB status                    # 各入口实际版本 + 全部计划进度
```

`pause/resume/rollback` 省略 `--plan` 时，暂停/恢复取最近的在途计划、
回退取最近创建的计划；多计划并行时建议显式带 `--plan`，避免误操作。
`status` 输出每个入口的 `effective_version`（实际生效版本）、最近计划
以及 `plans` 全量列表；计划内入口状态为
`PENDING / SWITCHING / SWITCHED / RESTORING / RESTORED`。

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

**分批门控。** 每个计划独立维护状态机，只在前一批所有入口 `SWITCHED`
后才把下一批置为 `SWITCHING`；多个计划的批次门控互不干扰，因此入口
不重叠的计划真正并行。暂停后已开始的批次允许收尾，新批次永不开始；
恢复后按原顺序推进。

**入口占用与整单拒绝。** 每个入口同一时刻至多被一个非终态计划占用
（以 `plan_entries` 为准）。新建计划若与任何在途计划入口重叠，整单
拒绝：不写计划、不写任务、不切换任何入口，不留部分占用。回退同理：
待恢复入口若被另一个在途计划占用，整单拒绝。

**任务台账与编号围栏。** 每次切换/恢复都在 `entry_tasks` 落一条
全局自增任务（`task_id` 即全局操作序）。入口只执行 `PENDING` 且
`task_id > entries.applied_task_id` 的任务，应用后把 `applied_task_id`
推进到该编号；编号更小的迟到任务直接标记 `STALE`，永不落地。因此
入口重启后从台账断点续跑，迟到的旧任务即使晚到也不能覆盖后续操作
已经生效的版本。

**回退。** 创建计划时快照每个入口发布前的实际版本（`base_version`）。
暂停后或发布 DONE 后都可受理回退；若还有批次正在收尾，先等其全部
实际启用新规则，再把本次发布中**所有实际切换过**的入口（`SWITCHING/
SWITCHED`）恢复到各自的 `base_version`，剩余批次保持 `PENDING` 永不
启动。若待恢复入口曾被**后续计划实际切换/恢复过**（台账里存在编号
更大的已应用任务），即使当前版本字符串恰好变回去了，也整单拒绝——
冲突判定基于操作序而非版本比较。所有目标入口实际恢复后计划才是
`ROLLED_BACK`。升级期间接纳的消息不回滚，继续参与回退后的判重，
直到被窗口自然淘汰。

**故障恢复。** 全部状态在 SQLite（WAL）：
- 发布器无状态，重启后继续跑幂等 `tick`，一轮内推进所有在途计划；
- 入口重启时沿用库中登记的生效版本与 `applied_task_id`，回填进度按
  `(入口, 规则版本)` 持久化、从断点续跑，台账任务按编号继续执行；
- 入口进程不在时，同一套 `store.ingest` 逻辑仍可直接对库接入
  （测试中的 `direct_ingest` 通道）。

**测试夹具。** `tests/fixtures/messages.json` 包含完全相同的重试消息和
"不同来源、相同 biz_id"的消息：v1（`source,biz_id`）下后者接纳，
v2（`biz_id`）下后者判重。

## 测试（单条命令，80 秒内跑完）

```bash
./scripts/run_tests.sh          # 串联下面两个套件，约 20 秒，129 项断言
python3 tests/e2e_test.py        # 基础套件：67 项，约 11 秒
python3 tests/parallel_e2e_test.py  # 并行套件：62 项，约 9 秒
```

### 基础套件 `e2e_test.py`（67 项）

1. 基础判重：重试拦截、多来源同标识、重复不占窗口、夹具回放
2. 跨批发布：批次门控（状态轨迹采样断言）、切换顺序、规则生效后行为
3. 暂停时回退：未开始批次不动、实际切换入口恢复发布前版本
4. 暂停 -> 恢复：按原顺序继续，门控不变
5. 发布完成后回退：DONE 可回退、全部 RESTORED、不可重复回退
6. 收尾中回退：先等批次实际启用新规则，再统一恢复（含入口重启续跑）
7. 故障恢复：发布器 kill/重启、入口 kill/重启、停用期间接入
8. 滑动窗口自然淘汰、EXPLAIN 验证覆盖索引点查
9. CLI 状态查询可读性

### 并行套件 `parallel_e2e_test.py`（62 项）

1. 离线并行：一个计划卡在离线入口，互不重叠的另一个计划照常 DONE；
   卡住计划的未开始批次保持 `PENDING`、入口不动
2. 按计划暂停/恢复：只作用于指定 `plan_id`，不影响其他在途计划
3. 建单冲突：与在途计划抢同一入口（含部分重叠）整单拒绝，
   `plans/entry_tasks` 计数不变，无部分占用或切换
4. 重启续跑：发布器与离线入口分别重启，任务从台账断点继续到 DONE
5. 回退冲突：与在途计划抢入口整单拒绝；入口被后续计划实际切换过，
   即使版本手动改回去，旧计划回退仍整单拒绝
6. 正常回退：只恢复本计划实际切换过的入口到各自基线，未开始批次不启动
7. 编号围栏：迟到的旧任务标记 `STALE` 不覆盖生效版本；编号更大的新
   任务正常应用
8. 查看：`list-plans` / `status` / `plan_progress_all` 展示并行计划与
   每个入口的 `actual_version`
