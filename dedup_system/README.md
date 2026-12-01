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
  store.py       # 入口存储：注册、按批准备游标、单条接入（索引点查）、窗口淘汰
  coordinator.py # 发布状态机：计划/批次/暂停/恢复/回退，幂等 tick
  entry.py       # 入口进程：HTTP /ingest + 任务循环（按批准备、实际切换/恢复）
  publisher.py   # 发布器进程：循环 tick，无状态，可随时重启
  cli.py         # 运维 CLI（短命命令）
tests/
  fixtures/messages.json        # 本地消息夹具（重试、多来源同标识）
  e2e_test.py                   # 端到端测试（69 项断言）
  verify_batch_prep.py          # 一条命令的批准备专项验证（47 项检查）
scripts/
  start_all.sh / stop_all.sh / run_tests.sh
  verify_batch_prep.sh          # 批准备专项验证的一条本地命令（80 秒内）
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

# 3) 两套本地验证（都要求 80 秒内完成）
./scripts/run_tests.sh              # 端到端回归：69 项断言，约 10 秒
./scripts/verify_batch_prep.sh      # 批准备专项：闲置版本积累 / 准备中重启 /
                                    # 回退首条完整窗口判重，47 项检查，约 6 秒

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

## 关键语义与设计

**判重与窗口。** 每个入口只与自己最近 N 条**已接纳**消息比较；重复消息
直接返回、不落库、不占窗口。接入返回 `accepted` 与实际使用的 `version`。
单条消息接纳时只为**至多三个版本**维护去重键（`store.ingest_key_versions`
按入口/计划状态做点查得到，不枚举 `rules`）：

1. 入口当前生效版本（判重本身使用，必写）；
2. 本入口所在批次**已经开始准备**的计划目标版本（`SWITCHING/SWITCHED/
   RESTORING`）——准备期新接纳的消息立即拥有新索引键；
3. 计划快照的发布前 `base_version`（回退目标；计划 DONE 后、回退受理前
   也覆盖）——升级期间接纳的消息在回退后仍能按发布前规则判重。

因此即使库里积累了几百个从不参与发布的闲置规则版本，单条消息的计算与
写入量也恒定（≤3 个版本、几条点查），与闲置规则数无关；验证脚本会用
300 个闲置版本实测这一点。窗口淘汰按 seq 滑动，被淘汰消息再投递会被
重新接纳（自然淘汰）。

**判重索引按批准备。** `msg_keys` 是 `(entry_id, version, key, seq)` 的
WITHOUT ROWID 覆盖索引，判重是带 seq 下界的索引点查（测试用 EXPLAIN
断言无全表 SCAN）。新规则版本的键**不在接入时全量预写**，而是按发布批次
准备：协调器把某批入口置为 `SWITCHING` 的同一事务里，为每个
`(计划, 入口, 目标版本)` 在 `index_prep` 建一条游标；入口任务循环只处理
本入口已开始的批次，每次取一个分块（默认 200 条，可用
`DEDUP_BACKFILL_CHUNK` 调小）补齐历史键，游标 `last_seq/done` 持久化，
进程重启后从断点续跑。批次严格按顺序推进：前一批全部 `SWITCHED` 后下一批
才会开始建索引。准备期间入口始终按当前实际规则接入；准备就绪后入口只做
`entries` 单行更新生效新版本——**接入与最终生效路径都不扫描全窗**，
全窗建键只发生在批次开始后的分块后台准备中。配合接入时对“准备目标版本”
的即时写键，切换后第一条消息即可按当时规则对完整窗口判重。

**不扫描历史窗口。** 判重点查走覆盖索引；切换/回退只是 `entries` 单行
更新；批次准备按分块短事务进行。`index_prep` 游标按计划隔离，同一规则
版本在不同计划/批次中会各自从头分块刷新当前窗口的键（`INSERT OR IGNORE`
幂等），因此重复发布同一版本也不会漏掉两次发布之间新接纳的消息。

**分批门控。** 状态机只在前一批所有入口 `SWITCHED` 后才把下一批置为
`SWITCHING` 并创建对应准备游标；入口分块准备完成后实际更新生效版本，
发布器下一轮 tick 核对 `index_prep.done` 与实际版本再确认。暂停后已开始
的批次允许收尾，新批次永不开始；恢复后按原顺序推进。

**回退。** 创建计划时快照每个入口发布前的实际版本（`base_version`）。
暂停后或发布 DONE 后都可受理回退；若还有批次正在收尾，先等其全部实际
启用新规则，再把本次发布中**所有实际切换过**的入口恢复到各自的
`base_version`，剩余批次保持 `PENDING`。所有目标入口实际恢复后计划才是
`ROLLED_BACK`。回退用的是该入口**本次发布前**的规则；准备或升级期间
接纳的消息不回滚，且因接入侧已为 `base_version` 写键、历史键由当时
生效版本覆盖，它们只要仍在窗内就参与回退后的判重（含 DONE 后、回退前
接纳的消息）。

**故障恢复。** 全部状态在 SQLite（WAL）：
- 发布器无状态，重启后继续跑幂等 `tick`；
- 入口重启时沿用库中登记的生效版本，按批准备进度按
  `(计划, 入口, 规则版本)` 持久化在 `index_prep`、从断点续跑；
- 入口进程不在时，同一套 `store.ingest` 逻辑仍可直接对库接入
  （测试中的 `direct_ingest` 通道），版本集合解析只依赖库内状态。

**测试夹具。** `tests/fixtures/messages.json` 包含完全相同的重试消息和
"不同来源、相同 biz_id"的消息：v1（`source,biz_id`）下后者接纳，
v2（`biz_id`）下后者判重。

## 验证命令

```bash
# 端到端回归：跨批发布、暂停/恢复、收尾中回退、故障恢复、窗口与索引
./scripts/run_tests.sh            # 69 项断言，约 10 秒，80 秒上限

# 批准备改造的一条专项命令（本任务要求的本地验证）
./scripts/verify_batch_prep.sh    # 47 项检查，实测约 6 秒，80 秒上限
```

`verify_batch_prep.sh` 会在临时目录建库并拉起真实的发布器与入口子进程，
逐项输出可读的 `[PASS]/[FAIL]` 与耗时读数，覆盖：

1. **闲置版本积累**：累计注册 300 个闲置规则版本，分 0/50/150/300 四波
   各接入 120 条，打印 ms/条；断言每条消息写键版本数 ≤ 3、`msg_keys`
   中没有任何 `idle-*` 键、单条耗时与无闲置同量级；
2. **准备中重启**：e1 窗口 160、分块 8 + 每块延迟，游标推进到 24 时
   `SIGTERM` 入口；断言断点已持久化（`done=0,last_seq=24`）、第二批 e2
   在此之前没有任何准备游标/ v2 键（批次门控）；同参数重启 e1 后游标
   不回退、越过断点继续，最终完成准备并实际切换 v2；
3. **回退**：切换后首条消息即命中批次回填的历史 v2 键；准备期消息、
   升级期 `up-1`、DONE 后 `done-1` 均有发布前 v1 键；回退到快照规则
   v1(`biz_id`) 后，首条跨来源重试 `up-1` 即被判重，历史/准备期/DONE
   期消息在窗内全部参与 v1 判重，全新 biz 正常接纳；
4. 收尾断言 EXPLAIN 覆盖索引、全库版本键上限与 CLI `status` 中的
   `prep` 游标可读性。

## 测试覆盖

1. 基础判重：重试拦截、多来源同标识、重复不占窗口、夹具回放
2. 跨批发布：批次门控（状态轨迹采样断言）、切换顺序、规则生效后行为
3. 暂停时回退：未开始批次不动、实际切换入口恢复发布前版本
4. 暂停 -> 恢复：按原顺序继续，门控不变（暂停前先停发布器做同步屏障，
   消除 CLI 暂停进程启动与发布器 tick 的调度竞争）
5. 发布完成后回退：DONE 可回退、全部 RESTORED、不可重复回退
6. 收尾中回退：先等批次实际启用新规则，再统一恢复（含入口重启续跑）
7. 故障恢复：发布器 kill/重启、入口 kill/重启、停用期间接入
8. 滑动窗口自然淘汰、EXPLAIN 验证覆盖索引点查
9. CLI 状态查询可读性（含 `index_prep` 准备游标）
10. 批准备专项：闲置版本隔离与常量工作量、准备中重启断点续跑、
    切换/回退首条消息完整窗口判重（`verify_batch_prep.py`，47 项）
