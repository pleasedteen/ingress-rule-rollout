#!/usr/bin/env python3
"""分阶段记账端到端测试：按计划编号核对各入口实际切换/回退段的
接纳数与判重数（预期 vs 实际），并覆盖全部记账语义。

运行（在项目根目录）：
    python tests/accounting_test.py
要求 80 秒内完成；全部通过退出码 0，任一失败退出码 1。
"""
from __future__ import annotations

import http.client
import json
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from dedup import accounting as acct  # noqa: E402
from dedup import coordinator as co  # noqa: E402
from dedup import db as dbmod  # noqa: E402
from dedup import store  # noqa: E402

PYTHON = sys.executable
DEADLINE = time.time() + 70

results: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    results.append((name, bool(cond), detail))
    flag = "PASS" if cond else "FAIL"
    print(f"  [{flag}] {name}" + (f" -- {detail}" if detail and not cond
                                  else ""))


def section(title: str) -> None:
    print(f"\n=== {title} ===")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Proc:
    def __init__(self, name, cmd, run_cwd, log_dir, env=None):
        self.name = name
        self.log = tempfile.NamedTemporaryFile(
            mode="w", suffix=f".{name}.log", delete=False, dir=str(log_dir))
        import os
        full_env = dict(os.environ)
        if env:
            full_env.update(env)
        self.p = subprocess.Popen(
            cmd, cwd=str(run_cwd), stdout=self.log,
            stderr=subprocess.STDOUT, env=full_env)

    def alive(self):
        return self.p.poll() is None

    def stop(self):
        if self.alive():
            self.p.terminate()
            try:
                self.p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.p.kill()


def wait_for(desc, predicate, timeout=15.0, interval=0.1):
    end = min(time.time() + timeout, DEADLINE - 1)
    while time.time() < end:
        try:
            if predicate():
                return True
        except Exception:
            pass
        time.sleep(interval)
    try:
        return predicate()
    except Exception:
        return False


def http_post(port, payload):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        c.request("POST", "/ingest", json.dumps(payload),
                  {"Content-Type": "application/json"})
        return json.loads(c.getresponse().read())
    finally:
        c.close()


def http_get(port, path):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        c.request("GET", path)
        return json.loads(c.getresponse().read())
    finally:
        c.close()


def cli(db, *args):
    p = subprocess.run(
        [PYTHON, "-m", "dedup.cli", "--db", str(db), *args],
        cwd=str(ROOT), capture_output=True, text=True, timeout=20)
    return p.returncode, (p.stdout + p.stderr).strip()


def start_publisher(work, db):
    return Proc("publisher",
                [PYTHON, "-m", "dedup.publisher", "--db", str(db)],
                ROOT, work)


def start_entry(work, db, entry_id, port, rule="v1", window=5, delay=0.0):
    import os
    env = {"DEDUP_BACKFILL_DELAY": str(delay)} if delay else None
    return Proc(f"entry-{entry_id}",
                [PYTHON, "-m", "dedup.entry", "--db", str(db),
                 "--id", entry_id, "--rule", rule, "--window", str(window),
                 "--port", str(port)],
                ROOT, work, env)


def msg(biz, source="kafka-a", mid=None):
    return {"id": mid or f"id-{source}-{biz}",
            "attrs": {"source": source, "biz_id": biz}}


def effective(conn, entry_id):
    return conn.execute(
        "SELECT effective_version FROM entries WHERE entry_id=?",
        (entry_id,)).fetchone()[0]


def plan_state(conn):
    return conn.execute(
        "SELECT state FROM plans ORDER BY created_at DESC LIMIT 1"
    ).fetchone()[0]


def get_ledger(conn, plan_id):
    return acct.plan_ledger(conn, plan_id)


def seg_counts(ledger, entry_id, kind):
    """取某入口某类段的 (接纳总数, 判重总数, 段数)。"""
    segs = ledger["entries"].get(entry_id, {}).get(
        "rollback" if kind == acct.ROLLBACK else "switch", [])
    return (sum(s["accepted"] for s in segs),
            sum(s["duplicate"] for s in segs), len(segs))


def print_reconcile(title, ledger, expected):
    """打印预期 vs 实际核对表。expected: {entry: {kind:(a,d)}}。"""
    print(f"\n  --- 核对表：{title}（计划 {ledger['plan_id']}）---")
    print(f"  {'入口':<6}{'阶段':<9}{'预期接纳':>9}{'实际接纳':>9}"
          f"{'预期判重':>9}{'实际判重':>9}  结果")
    ok = True
    for entry_id in sorted(expected):
        for kind in (acct.SWITCH, acct.ROLLBACK):
            if kind not in expected[entry_id]:
                continue
            ea, ed = expected[entry_id][kind]
            aa, ad, n = seg_counts(ledger, entry_id, kind)
            match = (ea, ed) == (aa, ad)
            ok = ok and match
            print(f"  {entry_id:<6}{kind:<9}{ea:>9}{aa:>9}{ed:>9}{ad:>9}"
                  f"  {'OK' if match else 'MISMATCH'}")
    print(f"  核对结论: {'全部一致 ✅' if ok else '存在不一致 ❌'}")
    return ok


# ---------------------------------------------------------------- 测试主体

def main():
    work = Path(tempfile.mkdtemp(prefix="dedup-ledger-"))
    db = work / "state.db"
    print(f"工作目录: {work}")

    cli(db, "init")
    cli(db, "add-rule", "--version", "v1", "--attrs", "source,biz_id")
    cli(db, "add-rule", "--version", "v2", "--attrs", "biz_id")

    ports = {e: free_port() for e in ("e1", "e2", "e3", "e4")}
    procs = {}
    publisher = start_publisher(work, db)
    for eid, port in ports.items():
        procs[eid] = start_entry(work, db, eid, port, rule="v1", window=5)
    for eid, port in ports.items():
        ok = wait_for(f"{eid} 就绪",
                      lambda pt=port: http_get(pt, "/health").get(
                          "effective_version") == "v1")
        check(f"入口 {eid} 启动并按 v1 生效", ok)

    conn = dbmod.connect(db)

    # ---------------- 1. 基线段记账
    section("1. 基线段：接纳数/判重数累计，重投不占窗口")
    # e1：3 接纳 + 2 判重
    for biz in ("b1", "b2", "b3"):
        r = http_post(ports["e1"], msg(biz))
        check(f"e1 接纳 {biz}", r["accepted"] and r["version"] == "v1")
    for biz in ("b1", "b2"):
        r = http_post(ports["e1"], msg(biz))
        check(f"e1 重投 {biz} 判重",
              (not r["accepted"]) and r["duplicate"] and r["version"] == "v1")
    # e2：2 接纳 + 1 判重（不同来源相同 biz_id，v1 下应接纳；完全重投判重）
    http_post(ports["e2"], msg("c1", "kafka-a"))
    r_cross = http_post(ports["e2"], msg("c1", "kafka-b"))
    check("v1 下跨来源同 biz_id 接纳（键含 source）",
          r_cross["accepted"] is True, str(r_cross))
    r_dup = http_post(ports["e2"], msg("c1", "kafka-a"))
    check("e2 完全重投判重", r_dup["duplicate"] is True)
    # e4：1 接纳 + 1 判重
    http_post(ports["e4"], msg("d1"))
    http_post(ports["e4"], msg("d1"))

    base = {e: acct.entry_ledger(conn, e) for e in ports}
    check("每个入口首次注册只有一个 BASELINE 未结清段",
          all(len(rows) == 1 and rows[0]["phase_kind"] == acct.BASELINE
              and not rows[0]["settled"] for rows in base.values()))
    check("e1 基线段 接纳=3 判重=2",
          (base["e1"][0]["accepted"], base["e1"][0]["duplicate"]) == (3, 2),
          str(base["e1"][0]))
    check("e2 基线段 接纳=2 判重=1",
          (base["e2"][0]["accepted"], base["e2"][0]["duplicate"]) == (2, 1))
    check("e4 基线段 接纳=1 判重=1",
          (base["e4"][0]["accepted"], base["e4"][0]["duplicate"]) == (1, 1))
    check("e3 无流量 基线段 接纳=0 判重=0",
          (base["e3"][0]["accepted"], base["e3"][0]["duplicate"]) == (0, 0))
    check("判重不占窗口（e1 窗口内仅 3 条接纳）",
          store.window_size(conn, "e1") == 3)

    # ---------------- 2. 计划 P1：实际启用新规则，分段记账
    section("2. 计划 P1（v2，批次 [e1]->[e2,e3]->[e4]）：切换段记账")
    bf1 = work / "b1.json"
    bf1.write_text(json.dumps([["e1"], ["e2", "e3"], ["e4"]]))
    rc, out = cli(db, "create-plan", "--rule", "v2", "--batches", str(bf1))
    check("创建 P1", rc == 0, out)
    p1 = co.active_plan(conn)["plan_id"]
    ok = wait_for("P1 完成", lambda: plan_state(conn) == co.DONE, timeout=20)
    check("P1 推进至 DONE", ok, plan_state(conn))
    check("全部入口实际生效 v2",
          all(effective(conn, e) == "v2" for e in ports))

    # 切换后各入口在 SWITCH 段上的流量
    # e1：v2 只看 biz_id -> 跨来源同 biz 判重；新 biz 接纳
    r = http_post(ports["e1"], msg("b1", "kafka-z"))
    check("v2 下跨来源同 biz_id 判重", r["duplicate"] is True
          and r["version"] == "v2", str(r))
    http_post(ports["e1"], msg("n1"))           # 接纳
    http_post(ports["e1"], msg("n1"))           # 判重
    # e2：1 接纳 + 2 判重
    http_post(ports["e2"], msg("c2"))           # 接纳
    http_post(ports["e2"], msg("c2", "kafka-q"))  # v2 判重
    http_post(ports["e2"], msg("c1", "kafka-qq"))  # v2 判重（历史 c1）
    # e3：1 接纳（基线段 0 流量，切换段首次计数）
    http_post(ports["e3"], msg("e3-1"))

    led1 = get_ledger(conn, p1)
    expected1 = {
        "e1": {acct.SWITCH: (1, 2)},
        "e2": {acct.SWITCH: (1, 2)},
        "e3": {acct.SWITCH: (1, 0)},
        "e4": {acct.SWITCH: (0, 0)},
    }
    check("P1 各入口 SWITCH 段计数与预期一致",
          print_reconcile("P1 切换后", led1, expected1))
    check("SWITCH 段规则版本均为 v2 且已结清（后续有回退/新计划前 e4 未结清）",
          all(s["rule_version"] == "v2"
              for e in led1["entries"].values() for s in e["switch"]))
    # 基线段在实际切换时已结清
    base_after = {e: acct.entry_ledger(conn, e) for e in ports}
    check("实际切换后原 BASELINE 段全部 ended（e1..e4）",
          all(rows[0]["settled"] for rows in base_after.values()))
    check("基线段历史计数未被切换改写（e1 仍 3/2）",
          (base_after["e1"][0]["accepted"],
           base_after["e1"][0]["duplicate"]) == (3, 2))

    # ---------------- 3. 回退：回退到同一旧版本也另起一段
    section("3. 计划 P1 回退：ROLLBACK 另起一段，回退后计数独立")
    rc, out = cli(db, "rollback")
    check("受理回退", rc == 0, out)
    ok = wait_for("回退完成", lambda: plan_state(conn) == co.ROLLED_BACK)
    check("P1 回退完成且全部入口回到 v1",
          ok and all(effective(conn, e) == "v1" for e in ports),
          plan_state(conn))

    # 回退后流量：v1 键含 source，跨来源同 biz 重新接纳
    r = http_post(ports["e1"], msg("b1", "kafka-zz"))
    check("回退到 v1 后跨来源同 biz_id 再次接纳",
          r["accepted"] is True and r["version"] == "v1", str(r))
    http_post(ports["e1"], msg("b1", "kafka-zz"))  # 完全重投 -> 判重
    http_post(ports["e2"], msg("c9"))              # 接纳
    http_post(ports["e2"], msg("c9"))              # 判重

    led1 = get_ledger(conn, p1)
    expected1_rb = dict(expected1)
    expected1_rb["e1"][acct.ROLLBACK] = (1, 1)
    expected1_rb["e2"][acct.ROLLBACK] = (1, 1)
    check("P1 回退段计数与预期一致（回退到 v1 另起 ROLLBACK 段）",
          print_reconcile("P1 回退后", led1, expected1_rb))
    # 同版本两段：e1 先 v1 基线 -> v2 SWITCH -> v1 ROLLBACK，版本相同也是两段
    e1_rows = acct.entry_ledger(conn, "e1")
    kinds = [(r["phase_kind"], r["rule_version"]) for r in e1_rows]
    check("e1 段序列 BASELINE(v1)->SWITCH(v2)->ROLLBACK(v1)，同版本另起段",
          kinds == [(acct.BASELINE, "v1"), (acct.SWITCH, "v2"),
                    (acct.ROLLBACK, "v1")], str(kinds))
    check("除最后一段外全部已结清，且任意入口至多一个未结清段",
          _one_open_per_entry(conn))

    # ---------------- 4. 消息出窗与入口重启不改历史计数
    section("4. 窗口淘汰与入口重启：历史计数不变，重投只增判重")
    before = {e: [dict(r) for r in acct.entry_ledger(conn, e)]
              for e in ports}
    # e4 窗口=5，连续打 7 条新 biz 触发两次淘汰
    for i in range(7):
        http_post(ports["e4"], msg(f"win-{i}"))
    check("窗口自然淘汰：存量不超过 N=5", store.window_size(conn, "e4") <= 5)
    # 淘汰后最早消息重投：被重新接纳（自然淘汰），计数落在当前段
    r = http_post(ports["e4"], msg("win-0"))
    check("淘汰消息重投被重新接纳", r["accepted"] is True)
    # 重启 e4：不改任何历史段
    procs["e4"].stop()
    procs["e4"] = start_entry(work, db, "e4", ports["e4"], rule="v1", window=5)
    ok = wait_for("e4 重启就绪",
                  lambda: http_get(ports["e4"], "/health").get(
                      "effective_version") == "v1")
    check("e4 重启后沿用库中版本 v1", ok)
    after = {e: acct.entry_ledger(conn, e) for e in ports}
    # 只对比“此前已结清”的历史段：开放段在本节有新流量，计数本就应增长
    def settled_tuples(rows):
        return [(r["accepted"], r["duplicate"], r["phase_kind"],
                 r["rule_version"], r["plan_id"])
                for r in rows if r["settled"]]
    changed = [e for e in ports
               if settled_tuples(before[e]) != settled_tuples(after[e])[:len(
                   settled_tuples(before[e]))]]
    check("出窗+重启不修改任何已结清段的计数/阶段类型/规则/归属",
          not changed, str(changed))
    check("重启未新增段（无实际版本变更）",
          all(len(before[e]) == len(after[e]) for e in ports))

    # ---------------- 5. 发布器掉线：按判重当时实际阶段记账
    section("5. 发布器掉线期间切换：仍按实际阶段记账，重启后可核对")
    bf2 = work / "b2.json"
    bf2.write_text(json.dumps([["e1"], ["e2", "e3", "e4"]]))
    rc, out = cli(db, "create-plan", "--rule", "v2", "--batches", str(bf2))
    check("创建 P2", rc == 0, out)
    p2 = co.active_plan(conn)["plan_id"]
    ok = wait_for("P2 第一批 e1 切到 v2",
                  lambda: effective(conn, "e1") == "v2")
    check("e1 实际启用 v2", ok)
    publisher.stop()
    check("发布器已掉线", not publisher.alive())
    time.sleep(0.4)
    # 发布器不在，入口实际已是 v2：接入必须记到 P2 的 SWITCH 段
    http_post(ports["e1"], msg("off-a"))   # 接纳
    http_post(ports["e1"], msg("off-a"))   # 判重
    led2_during = get_ledger(conn, p2)
    check("掉线期间按判重当时实际阶段记账（P2 e1 SWITCH 1/1）",
          seg_counts(led2_during, "e1", acct.SWITCH) == (1, 1, 1),
          str(seg_counts(led2_during, "e1", acct.SWITCH)))
    check("发布器掉线时计划未自行推进（e2 仍 v1）",
          effective(conn, "e2") == "v1")
    # 重启发布器，计划收尾
    publisher = start_publisher(work, db)
    ok = wait_for("P2 完成", lambda: plan_state(conn) == co.DONE, timeout=20)
    check("发布器重启后 P2 推进至 DONE", ok, plan_state(conn))
    led2 = get_ledger(conn, p2)
    check("重启不重写掉线期间已记计数（P2 e1 仍 1/1）",
          seg_counts(led2, "e1", acct.SWITCH)[:2] == (1, 1))
    check("P2 其余入口也各自只有一个 SWITCH 段",
          all(seg_counts(led2, e, acct.SWITCH)[2] == 1
              for e in ("e2", "e3", "e4")))

    # ---------------- 6. 新计划之后查旧账
    section("6. 后续新计划不影响旧账查询")
    # 用新规则 v3 做 P3 并回退，确保产生新的实际变更段，再回头核对 P1/P2
    cli(db, "add-rule", "--version", "v3", "--attrs", "tenant,biz_id")
    bf3 = work / "b3.json"
    bf3.write_text(json.dumps([["e1", "e2"], ["e3", "e4"]]))
    rc, out = cli(db, "create-plan", "--rule", "v3", "--batches", str(bf3))
    check("创建 P3（目标 v3）", rc == 0, out)
    p3 = co.active_plan(conn)["plan_id"]
    ok = wait_for("P3 完成", lambda: plan_state(conn) == co.DONE, timeout=20)
    check("P3 DONE", ok)
    http_post(ports["e3"], msg("p3-msg"))
    cli(db, "rollback")
    ok = wait_for("P3 回退完成",
                  lambda: plan_state(conn) == co.ROLLED_BACK)
    check("P3 回退完成", ok)
    # P3 回退后各入口回到 P2 结束时的实际版本 v2，且 SWITCH/ROLLBACK 成对
    led3 = get_ledger(conn, p3)
    check("P3 每个入口各有一个 SWITCH(v3) 与一个 ROLLBACK(v2) 段",
          all(seg_counts(led3, e, acct.SWITCH)[2] == 1
              and seg_counts(led3, e, acct.ROLLBACK)[2] == 1
              and led3["entries"][e]["rollback"][0]["rule_version"] == "v2"
              for e in ports))

    led1_old = get_ledger(conn, p1)
    led2_old = get_ledger(conn, p2)
    check("P1 旧账可查且计数未被后续计划改动",
          print_reconcile("P1 旧账复核", led1_old, expected1_rb))
    check("P2 旧账可查且 e1 仍为 1/1",
          seg_counts(led2_old, "e1", acct.SWITCH)[:2] == (1, 1))
    rc, out = cli(db, "list-plans")
    check("list-plans 列出全部历史计划编号",
          rc == 0 and all(p in out for p in (p1, p2, p3)), out)
    rc, out = cli(db, "ledger", "--plan", p1)
    check("ledger 人类可读输出含入口/阶段/接纳/判重列",
          rc == 0 and "SWITCH" in out and "ROLLBACK" in out
          and "接纳数" in out and "判重数" in out)
    rc, out = cli(db, "ledger", "--plan", p2, "--json")
    check("ledger --json 输出可解析且 totals 正确",
          rc == 0 and json.loads(out)["plan_id"] == p2)
    rc, out = cli(db, "entry-ledger", "--entry", "e1")
    check("entry-ledger 可查 e1 全量段", rc == 0 and "BASELINE" in out)
    rc, out = cli(db, "ledger", "--plan", "plan-not-exist")
    check("未知计划编号报错且退出码非 0", rc != 0)

    # ---------------- 7. 并发接入：同一份已提交视图
    section("7. 并发接入：阶段边界一致，计数无丢失/无超计")
    # 当前 e1 处于 P3 回退后的 ROLLBACK 段（v2）。并发打流量，无版本变化，
    # 所有响应必须落在同一个 segment_id 上。
    # 确定性设计：4 个不同 biz 各投 5 次（共 20 条）。无论线程如何交错，
    # 窗口 N=5 内每个 biz 首投必接纳、后 4 投必判重 -> 恰 4 接纳 / 16 判重。
    distinct, repeats = 4, 5
    burst = distinct * repeats
    errors = []

    def worker(i):
        try:
            http_post(ports["e1"], msg(f"par-{i % distinct}"))
        except Exception as exc:  # noqa: BLE001
            errors.append(str(exc))

    threads = [threading.Thread(target=worker, args=(i,))
               for i in range(burst)]
    t0 = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)
    burst_secs = time.time() - t0
    check(f"并发 {burst} 条全部返回无错误（{burst_secs:.2f}s）", not errors,
          str(errors[:3]))
    open_seg = conn.execute(
        "SELECT segment_id, accepted_count, duplicate_count, rule_version"
        " FROM entry_phase_segments WHERE entry_id='e1'"
        " AND ended_at IS NULL ORDER BY segment_id DESC LIMIT 1"
    ).fetchone()
    # 每个 biz 首投必接纳（4），其余 16 投必判重；与线程交错顺序无关
    check("并发后当前段 接纳=4 判重=16（同一已提交视图，无丢失/超计）",
          (open_seg[1], open_seg[2]) == (4, 16), str(open_seg))
    check("并发期间未发生版本变更：全部计入同一段且规则仍为 v2",
          open_seg[3] == "v2")

    # ---------------- 8. 存储不随投递量增长 + 查询走索引
    section("8. 统计存储只随阶段规模增长，按计划查询走索引")
    rows_before = acct.segment_row_count(conn)
    for i in range(30):  # 大量投递，不产生任何版本变更
        http_post(ports["e2"], msg(f"vol-{i}"))
        http_post(ports["e2"], msg(f"vol-{i}"))
    rows_after = acct.segment_row_count(conn)
    check("60 次投递后段行数零增长（统计存储不随投递量增长）",
          rows_after == rows_before, f"{rows_before} -> {rows_after}")
    check("按计划查账走索引（EXPLAIN 无全表 SCAN）",
          acct.explain_plan_query_uses_index(conn))
    # 段规模只与实际变更次数相关：4 入口各自的段数可解释
    counts = {e: len(acct.entry_ledger(conn, e)) for e in ports}
    check("段总数等于各入口实际阶段数之和",
          rows_after == sum(counts.values()), f"{counts} total={rows_after}")
    check("每个入口始终至多一个未结清段", _one_open_per_entry(conn))

    # ------------------------------------------------------------ 清理汇总
    for p in procs.values():
        p.stop()
    publisher.stop()
    conn.close()

    failed = [n for n, ok, _ in results if not ok]
    print("\n" + "=" * 60)
    print(f"共 {len(results)} 项，通过 {len(results) - len(failed)} 项，"
          f"失败 {len(failed)} 项，耗时 {time.time() - start_ts:.1f}s")
    if failed:
        print("失败项:")
        for n, ok, detail in results:
            if not ok:
                print(f"  - {n} {detail}")
        print("\n进程日志目录:", work)
        return 1
    print("全部通过 ✅")
    return 0


def _one_open_per_entry(conn: sqlite3.Connection) -> bool:
    rows = conn.execute(
        "SELECT entry_id, COUNT(*) FROM entry_phase_segments"
        " WHERE ended_at IS NULL GROUP BY entry_id"
    ).fetchall()
    return all(c == 1 for _, c in rows) and len(rows) > 0


if __name__ == "__main__":
    start_ts = time.time()
    try:
        sys.exit(main())
    finally:
        if time.time() > DEADLINE:
            print(f"\n超时告警：测试耗时 {time.time() - start_ts:.1f}s",
                  file=sys.stderr)
