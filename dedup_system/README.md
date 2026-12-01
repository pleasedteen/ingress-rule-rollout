# 本地消息判重系统

纯 Python 3（仅标准库）实现的本地消息判重系统：一个**发布器**和多个可独立
启停的**消息入口**，共享一个 SQLite 库持久化规则、发布计划和各入口的接纳
历史。上游重试的重复投递、不同来源使用相同标识的场景都由"规则版本化的
去重键"处理；规则发布支持分批、暂停/恢复、回退，且发布器和入口分别重启
后未完成的操作可以继续。

## 目录结构

```
dedup/
  db.py          # SQLite 连接（WAL）与建表（含灰度采样表与旧库迁移）
  keys.py        # 去重键构造（规则属性有序拼接，缺属性用哨兵）
  store.py       # 入口存储：注册、分块回填、单条接入（索引点查）、窗口淘汰
  gray.py        # 可选灰度门槛：切换后前 N 次判重的同窗口对照采样与触线记账
  coordinator.py # 发布状态机：计划/批次/暂停/恢复/回退/灰度门控与自动熔断，幂等 tick
  entry.py       # 入口进程：HTTP /ingest + 任务循环（回填、实际切换/恢复）
  publisher.py   # 发布器进程：循环 tick，无状态，可随时重启
  cli.py         # 运维 CLI（短命命令，create-plan 支持 --gray N:K）
tests/
  fixtures/messages.json  # 本地消息夹具（重试、多来源同标识）
  e2e_test.py              # 端到端测试（67 项断言）
  gray_verify.py           # 灰度门槛离线验证（55 项检查，约 6 秒）
scripts/
  start_all.sh / stop_all.sh / run_tests.sh
  gray_check.sh            # 一条命令：80 秒内验证灰度放行与熔断并输出可读结果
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

# 3b) 灰度门槛专项离线验证（约 6 秒，55 项检查；验证放行 + 熔断 + 重启持久化）
./scripts/gray_check.sh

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

# 可选灰度门槛：N=6（每入口切换后采集前 6 次有效判重），K=2（新拦旧纳累计 2 次触线）
python3 -m dedup.cli --db $DB create-plan --rule v2 --batches /tmp/batches.json \
  --gray-samples 6 --gray-trip 2
# 等价简写 / JSON 配置：
#   --gray 6:2
#   --gray-config /tmp/gray.json   # {"sample_n": 6, "trip_k": 2}
# 不带任何灰度参数时完全沿用原发布行为（切换确认不等待采样）。

python3 -m dedup.cli --db $DB pause      # 暂停确认：已开始批次可收尾，不开始新批次
python3 -m dedup.cli --db $DB resume     # 恢复后按原顺序推进
python3 -m dedup.cli --db $DB rollback   # 暂停后或发布完成后都可回退
python3 -m dedup.cli --db $DB status     # 各入口实际生效版本 + 发布进度 + 灰度采样账
```

`status` 输出每个入口的 `effective_version`（实际生效版本）以及计划内每个
入口的状态：`PENDING / SWITCHING / SWITCHED / RESTORING / RESTORED`。
灰度计划还会输出 `plan.gray`：`sample_n / trip_k / fuse_reason`
（`gray_trip` 表示灰度自动熔断，`manual` 表示人工回退）以及每个入口的
`samples / hits / tripped` 采样账。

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

**灰度门槛（可选，默认关闭）。** 创建计划时可用 `--gray-samples N
--gray-trip K`（或 `--gray N:K` / `--gray-config`）开启。开启后：

- 每个**本次实际切换**的入口在本计划下独立记账（`gray_samples` 表，
  建计划时即落库），只采集**实际切换生效之后**的前 N 次有效判重；
  接纳和拦截都计 1 个样本，精确重试这类重复拦截也计入，但重复消息
  不落库、不占窗口。
- 每次判重都在接入事务内、用**本次判重前**的同一滑动窗口下界，按该
  入口快照的发布前规则 `base_version` 再做一次 `msg_keys` 覆盖索引
  点查对照；只有「实际新版判重拦截、而发布前规则在同一窗口会接纳」
  的请求计 1 次触线观察（`hits`）。实际接入始终按生效规则处理，灰度
  记账纯观测，不改变接纳结果；对照也是索引点查，单次接入不扫全窗。
- 批次内每个入口都采满 N 且 `hits < K`（无入口 `tripped`）才确认
  `SWITCHED`；**全批采满且无入口触线**才放行下一批，末批如此才确认
  计划 `DONE`。任一入口 `hits` 累计达 K 立即置 `tripped`，发布器
  下一轮 tick 把计划转为 `ROLLING_BACK`（`fuse_reason=gray_trip`），
  停止放行新批次；随后沿用回退状态机：先等**当前批**全部实际启用新
  规则，再把本次发布中**所有实际切换过**的入口（含此前已过闸批次）
  恢复到各自的 `base_version`，剩余批次保持 `PENDING`，最终
  `ROLLED_BACK`。
- 样本数、`hits/tripped`、采样边界（计划×入口、N/K、base/target）
  与熔断决定全部在 SQLite：发布器重启后幂等 tick 继续门控/回退，
  入口重启后注册沿用生效版本、采样账从断点继续，不会重复计数或丢边界。
- 关闭灰度（不传灰度参数）时 `plans.gray_sample_n/gray_trip_k` 为
  NULL，状态机走原始路径：回填就绪且实际生效即确认 `SWITCHED`，
  不产生采样账，原有 67 项端到端断言行为不变。

**回退。** 创建计划时快照每个入口发布前的实际版本（`base_version`）。
暂停后或发布 DONE 后都可受理回退；若还有批次正在收尾，先等其全部实际
启用新规则，再把本次发布中**所有实际切换过**的入口恢复到各自的
`base_version`，剩余批次保持 `PENDING`。所有目标入口实际恢复后计划才是
`ROLLED_BACK`。升级期间接纳的消息不回滚，继续参与回退后的判重，直到被
窗口自然淘汰。

**故障恢复。** 全部状态在 SQLite（WAL）：
- 发布器无状态，重启后继续跑幂等 `tick`（灰度门控与 `gray_trip`
  熔断决定同样持久，重启后继续采样确认或回退）；
- 入口重启时沿用库中登记的生效版本，回填进度按 `(入口, 规则版本)`
  持久化、从断点续跑；灰度样本账按 `(计划, 入口)` 持久化，重启后
  已采样本与采样边界不丢、不重计；
- 入口进程不在时，同一套 `store.ingest` 逻辑仍可直接对库接入
  （测试中的 `direct_ingest` 通道，灰度记账同样生效）。

**测试夹具。** `tests/fixtures/messages.json` 包含完全相同的重试消息和
"不同来源、相同 biz_id"的消息：v1（`source,biz_id`）下后者接纳，
v2（`biz_id`）下后者判重。

## 测试覆盖（67 项断言，约 15 秒）

1. 基础判重：重试拦截、多来源同标识、重复不占窗口、夹具回放
2. 跨批发布：批次门控（状态轨迹采样断言）、切换顺序、规则生效后行为
3. 暂停时回退：未开始批次不动、实际切换入口恢复发布前版本
4. 暂停 -> 恢复：按原顺序继续，门控不变
5. 发布完成后回退：DONE 可回退、全部 RESTORED、不可重复回退
6. 收尾中回退：先等批次实际启用新规则，再统一恢复（含入口重启续跑）
7. 故障恢复：发布器 kill/重启、入口 kill/重启、停用期间接入
8. 滑动窗口自然淘汰、EXPLAIN 验证覆盖索引点查
9. CLI 状态查询可读性

## 灰度门槛离线验证（`scripts/gray_check.sh`，55 项检查，约 6 秒，80 秒预算）

一条纯本地命令（仅标准库），自动拉起发布器与 2~3 个真实入口进程，
输出逐项 `[PASS]/[FAIL]` 与中文结论，退出码 0 表示全部通过：

- **库内语义快查**：关闭灰度沿用原路径且无采样行；N 次采满无触线才
  `SWITCHED -> DONE`；两次「新拦旧纳」触线后自动 `ROLLING_BACK` 并
  恢复到 `base_version`，回退后样本边界冻结；N/K 参数校验与
  `--gray-config` 解析；第二批触线时第一批已过闸入口也统一恢复；
  灰度对照查询走覆盖索引点查。
- **放行场景**（N=6/K=3，批次 `[e1]->[e2]`）：每入口 6 次判重
  （接纳 + 精确重试拦截混合），中途重启发布器与入口，样本仍为
  `samples=2/hits=0`；全批采满无触线才逐批放行至 `DONE`，
  `status` 输出完整灰度账。
- **熔断场景**（N=8/K=2，批次 `[[e1,e2],[e3]]`）：用 v1
  `(source,biz_id)` 与 v2 `(biz_id)` 的差异构造 2 次确定性
  「新版拦截、旧版同窗口接纳」；触线后立即 `ROLLING_BACK`
  (`fuse_reason=gray_trip`)，带延迟的 e2 在当前批全部启用后才随
  e1 一起恢复 v1，e3 始终 `PENDING`；期间重启发布器与 e2，
  回退决定与采样账持久有效；状态轨迹断言「e2 启用 v2 早于
  RESTORING 下发」。

运行：

```bash
./scripts/gray_check.sh          # 等价于 python3 tests/gray_verify.py
```
