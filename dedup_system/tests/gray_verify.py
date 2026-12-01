#!/usr/bin/env python3
"""灰度门槛离线验证：一条命令在 80 秒内验证“放行”与“熔断”，输出可读结果。

运行（在项目根目录）：
    bash scripts/gray_check.sh
或：
    python3 tests/gray_verify.py

覆盖：
  0. 库内语义快查：关闭灰度沿用原行为、采满过闸、触线熔断→恢复、N 计数口径、
     CLI 灰度配置解析；
  1. 放行场景（真实发布器 + 入口进程 + HTTP）：N=6/K=3，批次 [e1]->[e2]，
     每入口 6 次判重（接纳+拦截混合），期间重启发布器与入口，样本不丢，
     全批采满且无触线 -> 逐批放行 -> DONE；
  2. 熔断场景：N=8/K=2，批次 [[e1,e2],[e3]]，e1 制造 2 次“新版拦截、
     旧版同窗口接纳” -> 触线即停；慢启用的 e2 在当前批全部启用后，
     e1/e2 才被恢复到发布前 v1，e3 始终 PENDING；期间重启发布器与 e2，
     回退决定与采样账持续有效。

全部检查通过退出码 0，任一失败退出码 1。脚本内部截止 72 秒
（scripts/gray_check.sh 外层另有 80 秒 timeout 兜底）。
"""
from __future__ import annotations

import http.client
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from dedup import coordinator as co  # noqa: E402
from dedup import db as dbmod  # noqa: E402
from dedup import store  # noqa: E402

PYTHON = sys.executable
START_TS = time.time()
DEADLINE = START_TS + 72.0

results: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> bool:
    results.append((name, bool(cond), detail))
    flag = "PASS" if cond else "FAIL"
    line = f"  [{flag}] {name}"
    if detail and not cond:
        line += f" -- {detail}"
    print(line, flush=True)
    return bool(cond)


def section(title: str) -> None:
    print(f"\n=== {title} ===", flush=True)


# ------------------------------------------------------------ 进程 / HTTP 工具

def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Proc:
    def __init__(self, name: str, cmd: list[str], work: Path,
                 env: dict[str, str] | None = None):
        log_dir = work / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        self.log = open(log_dir / f"{name}.log", "w")
        full_env = dict(os.environ)
        if env:
            full_env.update(env)
        self.p = subprocess.Popen(
            cmd, cwd=str(ROOT), stdout=self.log,
            stderr=subprocess.STDOUT, env=full_env)
        self.name = name

    def alive(self) -> bool:
        return self.p.poll() is None

    def stop(self) -> None:
        if self.alive():
            self.p.terminate()
            try:
                self.p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.p.kill()
                self.p.wait(timeout=5)
        try:
            self.log.close()
        except OSError:
            pass


def wait_for(desc: str, predicate, timeout: float = 15.0,
             interval: float = 0.05) -> bool:
    end = min(time.time() + timeout, DEADLINE - 1)
    while time.time() < end:
        try:
            if predicate():
                return True
        except Exception:
            pass
        time.sleep(interval)
    try:
        return bool(predicate())
    except Exception:
        return False


def http_post(port: int, payload: dict) -> dict:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request("POST", "/ingest", json.dumps(payload),
                     {"Content-Type": "application/json"})
        resp = conn.getresponse()
        return json.loads(resp.read())
    finally:
        conn.close()


def http_get(port: int, path: str = "/health") -> dict:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request("GET", path)
        resp = conn.getresponse()
        return json.loads(resp.read())
    finally:
        conn.close()


def cli(work: Path, db: Path, *args: str) -> tuple[int, str, str]:
    p = subprocess.run(
        [PYTHON, "-m", "dedup.cli", "--db", str(db), *args],
        cwd=str(ROOT), capture_output=True, text=True, timeout=20)
    return p.returncode, p.stdout.strip(), p.stderr.strip()


def start_publisher(db: Path) -> Proc:
    return Proc("publisher", [PYTHON, "-m", "dedup.publisher",
                              "--db", str(db)], Path(db).parent)


def start_entry(db: Path, entry_id: str, port: int, window: int = 20,
                delay: float = 0.0) -> Proc:
    env = {"DEDUP_BACKFILL_DELAY": str(delay)} if delay else None
    return Proc(f"entry-{entry_id}",
                [PYTHON, "-m", "dedup.entry", "--db", str(db),
                 "--id", entry_id, "--rule", "v1",
                 "--window", str(window), "--port", str(port)],
                Path(db).parent, env=env)


def msg(biz: str, source: str = "kafka-a", mid: str | None = None) -> dict:
    return {"id": mid or f"id-{source}-{biz}",
            "attrs": {"source": source, "biz_id": biz}}


def plan_state(conn: sqlite3.Connection) -> str | None:
    row = conn.execute(
        "SELECT state FROM plans ORDER BY created_at DESC LIMIT 1").fetchone()
    return row[0] if row else None


def pe_states(conn: sqlite3.Connection, plan_id: str) -> dict[str, str]:
    return dict(conn.execute(
        "SELECT entry_id, state FROM plan_entries WHERE plan_id=?",
        (plan_id,)).fetchall())


def gray_row(conn: sqlite3.Connection, plan_id: str,
             entry_id: str) -> tuple[int, int, int] | None:
    row = conn.execute(
        "SELECT samples, hits, tripped FROM gray_samples"
        " WHERE plan_id=? AND entry_id=?", (plan_id, entry_id)).fetchone()
    return None if row is None else (row[0], row[1], row[2])


class TraceSampler:
    """高频采样计划状态 + 各入口实际版本，用于断言“先全部启用再恢复”。"""

    def __init__(self, db: Path, plan_id: str, interval: float = 0.02):
        self.conn = dbmod.connect(db)
        self.plan_id = plan_id
        self.interval = interval
        self.trace: list[dict[str, Any]] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                states = pe_states(self.conn, self.plan_id)
                eff = dict(self.conn.execute(
                    "SELECT entry_id, effective_version FROM entries")
                    .fetchall())
                pstate = self.conn.execute(
                    "SELECT state FROM plans WHERE plan_id=?",
                    (self.plan_id,)).fetchone()[0]
                self.trace.append({"plan": pstate, "states": states,
                                   "eff": eff})
            except sqlite3.Error:
                pass
            self._stop.wait(self.interval)

    def start(self) -> "TraceSampler":
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=2)
        self.conn.close()


def setup_rules(db: Path) -> None:
    conn = dbmod.connect(db)
    dbmod.init_db(conn)
    co.add_rule(conn, "v1", ["source", "biz_id"])
    co.add_rule(conn, "v2", ["biz_id"])
    conn.close()


# ------------------------------------------------------------ 0. 库内语义快查

def inprocess_checks(work: Path) -> None:
    section("0. 库内语义快查（直接调用 store / coordinator，确定性）")

    # 0.1 关闭灰度：create_plan 不带灰度参数 -> 无采样行、切换确认不等待样本
    db = work / "off.db"
    conn = dbmod.connect(db)
    dbmod.init_db(conn)
    co.add_rule(conn, "v1", ["source", "biz_id"])
    co.add_rule(conn, "v2", ["biz_id"])
    store.register_entry(conn, "u1", "v1", 10)
    co.create_plan(conn, "v2", [["u1"]])
    co.tick(conn)  # 批次 -> SWITCHING
    for _ in range(20):
        if store.backfill_ready(conn, "u1", "v2"):
            break
        store.backfill_once(conn, "u1", "v2")
    conn.execute("UPDATE entries SET effective_version='v2' WHERE entry_id='u1'")
    co.tick(conn)  # 无灰度：实际启用即 SWITCHED
    state = conn.execute(
        "SELECT state FROM plan_entries WHERE entry_id='u1'").fetchone()[0]
    check("关闭灰度时沿用原行为：实际启用即确认 SWITCHED（不等样本）",
          state == co.SWITCHED, f"state={state}")
    check("关闭灰度时不产生任何 gray_samples 行",
          conn.execute("SELECT COUNT(*) FROM gray_samples").fetchone()[0] == 0)
    check("plan_progress.gray 为 None",
          co.plan_progress(conn)["gray"] is None)
    conn.close()

    # 0.2 放行闸：N=3/K=5，3 次干净判重（接纳）后才 SWITCHED -> DONE
    db = work / "pass.db"
    conn = dbmod.connect(db)
    dbmod.init_db(conn)
    co.add_rule(conn, "v1", ["source", "biz_id"])
    co.add_rule(conn, "v2", ["biz_id"])
    store.register_entry(conn, "u1", "v1", 10)
    store.ingest(conn, "u1", msg("seed-a"), 10)
    pid = co.create_plan(conn, "v2", [["u1"]], 3, 5)["plan_id"]
    co.tick(conn)
    for _ in range(20):
        if store.backfill_ready(conn, "u1", "v2"):
            break
        store.backfill_once(conn, "u1", "v2")
    conn.execute("UPDATE entries SET effective_version='v2' WHERE entry_id='u1'")
    co.tick(conn)
    state = conn.execute(
        "SELECT state FROM plan_entries WHERE entry_id='u1'").fetchone()[0]
    check("灰度采集中入口保持 SWITCHING（不提前过闸）",
          state == co.SWITCHING, f"state={state}")
    for b in ("c1", "c2", "c3"):
        r = store.ingest(conn, "u1", msg(b), 10)
        assert r["accepted"] and r["version"] == "v2"
    co.tick(conn)  # 采满 -> 入口确认 SWITCHED
    co.tick(conn)  # 下一轮 tick 用最新快照把计划收尾 DONE（与发布器循环一致）
    state = conn.execute(
        "SELECT state FROM plan_entries WHERE entry_id='u1'").fetchone()[0]
    pstate = conn.execute("SELECT state FROM plans WHERE plan_id=?",
                          (pid,)).fetchone()[0]
    g = gray_row(conn, pid, "u1")
    check("采满 N=3 且无触线 -> 入口 SWITCHED、计划 DONE",
          state == co.SWITCHED and pstate == co.DONE,
          f"entry={state} plan={pstate}")
    check("采样账 samples=3/hits=0/tripped=0", g == (3, 0, 0), str(g))
    conn.close()

    # 0.3 熔断：N=4/K=2，两次“新拦旧纳” -> tripped -> ROLLING_BACK -> 恢复
    db = work / "fuse.db"
    conn = dbmod.connect(db)
    dbmod.init_db(conn)
    co.add_rule(conn, "v1", ["source", "biz_id"])
    co.add_rule(conn, "v2", ["biz_id"])
    store.register_entry(conn, "u1", "v1", 10)
    store.ingest(conn, "u1", msg("fz", "kafka-a"), 10)  # v1 时代种子
    pid = co.create_plan(conn, "v2", [["u1"]], 4, 2)["plan_id"]
    co.tick(conn)
    for _ in range(20):
        if store.backfill_ready(conn, "u1", "v2"):
            break
        store.backfill_once(conn, "u1", "v2")
    conn.execute("UPDATE entries SET effective_version='v2' WHERE entry_id='u1'")
    co.tick(conn)
    h1 = store.ingest(conn, "u1", msg("fz", "kafka-b"), 10)
    g1 = gray_row(conn, pid, "u1")
    check("对照口径：跨来源同 biz 被新版 v2 拦截",
          h1["accepted"] is False and h1["duplicate"] is True
          and h1["version"] == "v2", str(h1))
    check("第 1 次新拦旧纳计入 hits=1（samples=1，未触线）",
          g1 == (1, 1, 0), str(g1))
    h2 = store.ingest(conn, "u1", msg("fz", "kafka-c"), 10)
    g2 = gray_row(conn, pid, "u1")
    check("第 2 次触线：samples=2/hits=2/tripped=1",
          g2 == (2, 2, 1), str(g2))
    st = co.tick(conn)
    check("tick 受理触线 -> 计划 ROLLING_BACK 且 fuse_reason=gray_trip",
          st is not None and st["state"] == co.ROLLING_BACK
          and st["fuse_reason"] == "gray_trip", str(st))
    co.tick(conn)  # 收尾确认 SWITCHED
    co.tick(conn)  # 下发 RESTORING
    conn.execute("UPDATE entries SET effective_version='v1' WHERE entry_id='u1'")
    co.tick(conn)  # 确认 RESTORED
    st = co.tick(conn)  # 快照滞后一拍，再 tick 收尾计划
    if st is None:  # 终态后 active_plan 返回 None，直接查库
        pstate = plan_state(conn)
    else:
        pstate = st["state"]
    eff = store.effective_version(conn, "u1")
    estate = conn.execute(
        "SELECT state FROM plan_entries WHERE entry_id='u1'").fetchone()[0]
    check("熔断回退完成：计划 ROLLED_BACK、入口 RESTORED 且实际回到 v1",
          pstate == co.ROLLED_BACK and estate == co.RESTORED and eff == "v1",
          f"plan={pstate} entry={estate} eff={eff}")
    probe = store.ingest(conn, "u1", msg("fz", "kafka-z"), 10)
    g3 = gray_row(conn, pid, "u1")
    check("回退后采样边界闭合：v1 正常接纳且 samples 不再增长（仍为 2）",
          probe["accepted"] is True and probe["version"] == "v1"
          and g3 == (2, 2, 1), f"probe={probe} gray={g3}")

    # 0.4 参数校验 + CLI 配置解析别名
    try:
        co.create_plan(conn, "v2", [["u1"]], gray_sample_n=2)
        check("只给 N 不给 K 被拒绝", False)
    except ValueError:
        check("只给 N 不给 K 被拒绝", True)
    try:
        co.create_plan(conn, "v2", [["u1"]], gray_sample_n=0, gray_trip_k=2)
        check("N=0 被拒绝", False)
    except ValueError:
        check("N=0 被拒绝", True)
    cfg = work / "gray-config.json"
    cfg.write_text(json.dumps({"sample_n": 3, "trip_k": 1}), encoding="utf-8")
    rc, out, err = cli(work, db, "create-plan", "--rule", "v2",
                        "--batches", str(_batches_file(work, [["u1"]])),
                        "--gray-config", str(cfg))
    check("CLI --gray-config 解析成功", rc == 0, out + err)
    row = conn.execute(
        "SELECT gray_sample_n, gray_trip_k FROM plans"
        " ORDER BY created_at DESC LIMIT 1").fetchone()
    check("--gray-config 落库 N=3/K=1", row == (3, 1), str(row))
    conn.close()

    # 0.5 跨批熔断：第二批的 u2 触线时，第一批已过闸 SWITCHED 的 u1
    #     也必须在统一回退中恢复到各自发布前版本；未开始的批次不动。
    db = work / "multibatch.db"
    conn = dbmod.connect(db)
    dbmod.init_db(conn)
    co.add_rule(conn, "v1", ["source", "biz_id"])
    co.add_rule(conn, "v2", ["biz_id"])
    store.register_entry(conn, "u1", "v1", 10)
    store.register_entry(conn, "u2", "v1", 10)
    store.ingest(conn, "u2", msg("mbz", "kafka-a"), 10)  # u2 的对照种子
    pid = co.create_plan(conn, "v2", [["u1"], ["u2"]], 2, 1)["plan_id"]
    co.tick(conn)  # 第一批 [u1] -> SWITCHING
    _sim_switch(conn, "u1", "v2")
    co.tick(conn)  # u1 采样中
    store.ingest(conn, "u1", msg("a1"), 10)
    store.ingest(conn, "u1", msg("a2"), 10)  # u1 采满 N=2，0 hits
    co.tick(conn)  # u1 -> SWITCHED
    co.tick(conn)  # 第二批 [u2] -> SWITCHING
    _sim_switch(conn, "u2", "v2")
    co.tick(conn)  # u2 采样中（samples=0）
    hit = store.ingest(conn, "u2", msg("mbz", "kafka-b"), 10)
    g_u2 = gray_row(conn, pid, "u2")
    check("跨批场景：u2 一次新拦旧纳即在 K=1 下触线",
          hit.get("accepted") is False and g_u2 == (1, 1, 1),
          f"hit={hit} gray={g_u2}")
    co.tick(conn)  # -> ROLLING_BACK
    co.tick(conn)  # drain：u2 实际已启用 -> SWITCHED
    co.tick(conn)  # u1/u2 同时下发 RESTORING
    conn.execute(
        "UPDATE entries SET effective_version='v1' WHERE entry_id IN ('u1','u2')")
    co.tick(conn)  # 两者 RESTORED（DB）
    co.tick(conn)  # 计划收尾 ROLLED_BACK
    states = pe_states(conn, pid)
    eff = {e: store.effective_version(conn, e) for e in ("u1", "u2")}
    pstate = plan_state(conn)
    check("第二批触线后，第一批已过闸的 u1 与触线的 u2 均恢复 v1/RESTORED",
          pstate == co.ROLLED_BACK and states == {"u1": co.RESTORED,
                                                   "u2": co.RESTORED}
          and eff == {"u1": "v1", "u2": "v1"},
          f"plan={pstate} states={states} eff={eff}")
    g_u1 = gray_row(conn, pid, "u1")
    check("第一批 u1 采样账保持 samples=2/hits=0/tripped=0",
          g_u1 == (2, 0, 0), str(g_u1))

    # 0.6 对照查询与实际判重一样走覆盖索引点查（单次接入不扫全窗）
    explain = conn.execute(
        "EXPLAIN QUERY PLAN SELECT 1 FROM msg_keys"
        " WHERE entry_id=? AND version=? AND key=? AND seq>=? LIMIT 1",
        ("u2", "v1", '["kafka-b","mbz"]', 0)).fetchall()
    plan_text = " ".join(p[3] for p in explain).upper()
    check("灰度对照查询走 msg_keys 索引点查（无全表 SCAN）",
          "SCAN" not in plan_text or "COVERING" in plan_text, plan_text)
    conn.close()


def _sim_switch(conn: sqlite3.Connection, entry_id: str, target: str) -> None:
    """模拟入口进程：分块回填完成后单行更新实际生效版本。"""
    for _ in range(30):
        if store.backfill_ready(conn, entry_id, target):
            break
        store.backfill_once(conn, entry_id, target)
    conn.execute("UPDATE entries SET effective_version=? WHERE entry_id=?",
                 (target, entry_id))


def _batches_file(work: Path, batches: list[list[str]]) -> Path:
    f = work / f"batches-{abs(hash(json.dumps(batches)))}.json"
    f.write_text(json.dumps(batches), encoding="utf-8")
    return f


# ------------------------------------------------------------ 1. 放行场景

def pass_scenario(work: Path) -> None:
    section("1. 放行场景：灰度 N=6/K=3，批次 [e1] -> [e2]，混合接纳/拦截")
    db = work / "pass-e2e.db"
    setup_rules(db)
    ports = {"e1": free_port(), "e2": free_port()}
    procs: list[Proc] = []
    publisher = start_publisher(db)
    procs.append(publisher)
    for eid, port in ports.items():
        p = start_entry(db, eid, port, window=20)
        procs.append(p)
    try:
        for eid, port in ports.items():
            ok = wait_for(f"{eid} 就绪 v1",
                          lambda pt=port: http_get(pt).get(
                              "effective_version") == "v1", timeout=15)
            check(f"放行场景入口 {eid} 启动并按 v1 生效", ok)

        bf = _batches_file(work, [["e1"], ["e2"]])
        rc, out, err = cli(work, db, "create-plan", "--rule", "v2",
                           "--batches", str(bf),
                           "--gray-samples", "6", "--gray-trip", "3")
        check("创建灰度计划（N=6 K=3）", rc == 0, out + err)
        conn = dbmod.connect(db)
        pid = co.active_plan(conn)["plan_id"]

        ok = wait_for("e1 实际切换到 v2",
                       lambda: store.effective_version(conn, "e1") == "v2")
        check("第一批 e1 实际启用 v2（采样开始）", ok)

        # e1 的前 2 次判重：1 次接纳 + 1 次完全重试拦截，均不计触线
        r1 = http_post(ports["e1"], msg("pass-1"))
        r2 = http_post(ports["e1"], msg("pass-1"))  # 完全相同的重试
        check("e1 样本1 接纳(v2)", r1.get("accepted") is True
              and r1.get("version") == "v2", str(r1))
        check("e1 样本2 重试被拦截(v2，拦截也计入样本)",
              r2.get("accepted") is False and r2.get("duplicate") is True
              and r2.get("version") == "v2", str(r2))
        ok = wait_for("e1 采样账到 2",
                      lambda: (gray_row(conn, pid, "e1") or (0,))[0] == 2)
        g = gray_row(conn, pid, "e1")
        check("重启前 e1 采样账 samples=2/hits=0", ok and g == (2, 0, 0),
              str(g))

        # 重启发布器 + 重启 e1：样本与采样边界必须保留
        publisher.stop()
        publisher = start_publisher(db)
        procs[0] = publisher
        procs[1].stop()  # e1 是第一个启动的入口
        procs[1] = start_entry(db, "e1", ports["e1"], window=20)
        ok = wait_for("重启后 e1 健康且沿用 v2",
                      lambda: http_get(ports["e1"]).get(
                          "effective_version") == "v2", timeout=15)
        check("e1 重启后沿用库中实际版本 v2", ok)
        g = gray_row(conn, pid, "e1")
        check("发布器+入口重启后样本仍为 samples=2/hits=0（边界有效）",
              g == (2, 0, 0), str(g))

        # 剩余 4 次：2 个新 biz 接纳（含跨来源但不同 biz）、1 个新 biz、
        # 1 次对 pass-2 的精确重试；合计 6 次，hits 始终为 0
        seq = [
            msg("pass-2", "kafka-a"),
            msg("pass-3", "kafka-b"),   # 跨来源但 biz 全新：两版都接纳
            msg("pass-2", "kafka-a"),   # 精确重试：新版拦截、旧版对照也拦截
            msg("pass-4", "kafka-a"),
        ]
        rest = [http_post(ports["e1"], m) for m in seq]
        expected = [True, True, False, True]
        got = [r.get("accepted") for r in rest]
        check("e1 后 4 次判重接纳/拦截序列符合预期", got == expected,
              f"got={got}")
        ok = wait_for("e1 采满 6 且过闸 SWITCHED", lambda: (
            gray_row(conn, pid, "e1") == (6, 0, 0)
            and pe_states(conn, pid).get("e1") == co.SWITCHED), timeout=15)
        check("e1 全批采满 N=6 且无触线 -> SWITCHED", ok,
              f"gray={gray_row(conn, pid, 'e1')} "
              f"states={pe_states(conn, pid)}")

        ok = wait_for("第二批 e2 实际切换 v2",
                      lambda: store.effective_version(conn, "e2") == "v2",
                      timeout=15)
        check("e1 过闸后第二批 e2 才开始切换（批次门控）", ok)
        for i in range(4):
            http_post(ports["e2"], msg(f"e2-pass-{i}"))
        http_post(ports["e2"], msg("e2-pass-0"))  # 重试拦截
        http_post(ports["e2"], msg("e2-pass-1"))  # 重试拦截
        ok = wait_for("e2 采满 6 且计划 DONE", lambda: (
            gray_row(conn, pid, "e2") == (6, 0, 0)
            and plan_state(conn) == co.DONE), timeout=20)
        check("e2 采满 N=6 无触线，末批完成 -> 计划 DONE", ok,
              f"gray={gray_row(conn, pid, 'e2')} "
              f"plan={plan_state(conn)}")
        check("放行后两入口实际均为 v2",
              store.effective_version(conn, "e1") == "v2"
              and store.effective_version(conn, "e2") == "v2")

        rc, out, err = cli(work, db, "status")
        status_ok = rc == 0
        try:
            status = json.loads(out)
            gray = status["plan"]["gray"]
            status_ok = status_ok and gray and gray["enabled"] is True \
                and gray["sample_n"] == 6 and gray["trip_k"] == 3 \
                and gray["fuse_reason"] is None \
                and gray["entries"]["e1"]["samples"] == 6 \
                and gray["entries"]["e2"]["samples"] == 6
        except (json.JSONDecodeError, KeyError) as exc:
            status_ok = False
            gray = f"parse error: {exc}; out={out[:200]}"
        check("CLI status 可读且包含灰度配置与每入口采样账", status_ok,
              str(gray)[:300])
        conn.close()
        print("  >> 放行验证结论：干净流量下全批采满即逐批放行至 DONE ✅",
              flush=True)
    except Exception as exc:  # noqa: BLE001
        check("放行场景无异常", False, repr(exc))
    finally:
        for p in procs:
            p.stop()


# ------------------------------------------------------------ 2. 熔断场景

def fuse_scenario(work: Path) -> None:
    section("2. 熔断场景：N=8/K=2，批次 [[e1,e2],[e3]]，"
            "e1 制造 2 次新拦旧纳后触线")
    db = work / "fuse-e2e.db"
    setup_rules(db)
    ports = {"e1": free_port(), "e2": free_port(), "e3": free_port()}
    procs: list[Proc] = []
    publisher = start_publisher(db)
    procs.append(publisher)
    procs.append(start_entry(db, "e1", ports["e1"], window=20, delay=0.0))
    # e2 回填/切换循环带 3s 额外延迟，制造“当前批尚未全部启用”的 drain 窗口
    procs.append(start_entry(db, "e2", ports["e2"], window=20, delay=3.0))
    procs.append(start_entry(db, "e3", ports["e3"], window=20, delay=0.0))
    sampler: TraceSampler | None = None
    try:
        for eid, port in ports.items():
            ok = wait_for(f"{eid} 就绪 v1",
                          lambda pt=port: http_get(pt).get(
                              "effective_version") == "v1", timeout=15)
            check(f"熔断场景入口 {eid} 启动并按 v1 生效", ok)

        # v1 时代种子：同 biz、source=kafka-a（窗口内，且 v2 键已由回填补齐）
        http_post(ports["e1"], msg("fz-1", "kafka-a"))
        http_post(ports["e1"], msg("fz-2", "kafka-a"))

        bf = _batches_file(work, [["e1", "e2"], ["e3"]])
        rc, out, err = cli(work, db, "create-plan", "--rule", "v2",
                           "--batches", str(bf), "--gray", "8:2")
        check("创建灰度计划（--gray 8:2 简写，N=8 K=2）", rc == 0,
              out + err)
        conn = dbmod.connect(db)
        pid = co.active_plan(conn)["plan_id"]
        sampler = TraceSampler(db, pid).start()

        ok = wait_for("e1 实际切换 v2",
                      lambda: store.effective_version(conn, "e1") == "v2")
        check("e1 先完成切换（e2 带延迟仍在收尾）", ok)

        h1 = http_post(ports["e1"], msg("fz-1", "kafka-b"))
        g1 = wait_for("e1 第 1 次触线观察入账",
                      lambda: gray_row(conn, pid, "e1") == (1, 1, 0))
        check("命中1：v2 拦截跨来源同 biz，v1 同窗口会接纳 -> hits=1",
              h1.get("accepted") is False and h1.get("version") == "v2"
              and g1, f"resp={h1} gray={gray_row(conn, pid, 'e1')}")

        h2 = http_post(ports["e1"], msg("fz-2", "kafka-b"))
        ok = wait_for("e1 触线标记 tripped=1",
                      lambda: (gray_row(conn, pid, "e1") or (0, 0, 0))[2] == 1)
        check("命中2：hits 达 K=2 -> 持久 tripped 标记",
              h2.get("accepted") is False and ok,
              f"resp={h2} gray={gray_row(conn, pid, 'e1')}")

        ok = wait_for("发布器 tick 受理触线 -> ROLLING_BACK/gray_trip",
                      lambda: plan_state(conn) == co.ROLLING_BACK
                      and conn.execute(
                          "SELECT fuse_reason FROM plans WHERE plan_id=?",
                          (pid,)).fetchone()[0] == "gray_trip", timeout=10)
        check("任一入口触线即停止放行：计划自动进入 ROLLING_BACK"
              "（fuse_reason=gray_trip）", ok,
              f"plan={plan_state(conn)} states={pe_states(conn, pid)}")

        # 当前批 drain 语义：e2 尚未实际启用 v2 时，回退不得越过它
        held = True
        hold_end = time.time() + 0.6
        while time.time() < hold_end:
            if store.effective_version(conn, "e2") == "v2" \
                    or plan_state(conn) != co.ROLLING_BACK:
                held = False
                break
            time.sleep(0.05)
        check("当前批 e2 未全部启用前回退保持等待（不提前恢复）", held,
              f"e2={store.effective_version(conn, 'e2')} "
              f"plan={plan_state(conn)}")

        # 重启发布器：ROLLING_BACK 回退决定持久，新发布器继续驱动
        publisher.stop()
        publisher = start_publisher(db)
        procs[0] = publisher
        check("熔断后发布器重启", publisher.alive())

        # 重启慢入口 e2（回填进度/状态在库，重启后续跑收尾），
        # 重启时把额外延迟调小以加快验证
        procs[2].stop()
        procs[2] = start_entry(db, "e2", ports["e2"], window=20, delay=0.3)
        check("收尾中的 e2 重启", procs[2].alive())

        ok = wait_for("当前批 e2 实际启用 v2（先全部启用）",
                      lambda: store.effective_version(conn, "e2") == "v2",
                      timeout=12)
        check("drain：e2 先实际启用新规则 v2", ok,
              f"e2={store.effective_version(conn, 'e2')}")

        ok = wait_for("熔断回退完成 -> ROLLED_BACK",
                      lambda: plan_state(conn) == co.ROLLED_BACK, timeout=25)
        check("回退流程完成：计划 ROLLED_BACK", ok,
              f"plan={plan_state(conn)} states={pe_states(conn, pid)}")

        final_eff = {e: store.effective_version(conn, e)
                     for e in ("e1", "e2", "e3")}
        states = pe_states(conn, pid)
        check("本次实际切换的 e1/e2 均恢复到发布前 v1",
              final_eff["e1"] == "v1" and final_eff["e2"] == "v1",
              str(final_eff))
        check("未开始的第三批 e3 始终未动（v1 / PENDING）",
              final_eff["e3"] == "v1" and states.get("e3") == co.PENDING,
              f"eff={final_eff} states={states}")
        check("e1/e2 计划条目均为 RESTORED",
              states.get("e1") == co.RESTORED and states.get("e2") == co.RESTORED,
              str(states))
        g = gray_row(conn, pid, "e1")
        check("触线入口采样账持久：samples=2/hits=2/tripped=1",
              g == (2, 2, 1), str(g))

        # 轨迹断言：e2 实际启用 v2 必须早于 RESTORING 下发（先启用后恢复）
        ordering = _ordering_ok(sampler.trace)
        check("状态轨迹顺序：e2 启用 v2 早于任一入口 RESTORING"
              "（先批内启用、后统一恢复）", ordering,
              _ordering_detail(sampler.trace))

        # 回退后采样边界闭合，且 v1 下对照请求正常接纳
        probe = http_post(ports["e1"], msg("fz-1", "kafka-z"))
        g_after = gray_row(conn, pid, "e1")
        check("回退后 e1 按 v1 正常接纳且样本账冻结在 2",
              probe.get("accepted") is True and probe.get("version") == "v1"
              and g_after == (2, 2, 1), f"probe={probe} gray={g_after}")

        rc, out, err = cli(work, db, "status")
        try:
            status = json.loads(out)
            gray = status["plan"]["gray"]
            readable = rc == 0 and gray["fuse_reason"] == "gray_trip" \
                and gray["entries"]["e1"]["tripped"] is True \
                and "e2" in gray["entries"] and "e3" in gray["entries"]
        except (json.JSONDecodeError, KeyError) as exc:
            readable = False
            gray = f"parse error {exc}: {out[:200]}"
        check("CLI status 可读展示熔断原因与全部入口采样账", readable, str(gray)[:300])
        conn.close()
        print("  >> 熔断验证结论：触线即停放行，当前批启用后自动恢复"
              "已切换入口至发布前版本 ✅", flush=True)
    except Exception as exc:  # noqa: BLE001
        check("熔断场景无异常", False, repr(exc))
    finally:
        if sampler is not None:
            sampler.stop()
        for p in procs:
            p.stop()


def _ordering_ok(trace: list[dict[str, Any]]) -> bool:
    i_e2_on = next((i for i, s in enumerate(trace)
                    if s["eff"].get("e2") == "v2"), None)
    i_restore = next((i for i, s in enumerate(trace)
                      if s["states"].get("e1") == co.RESTORING
                      or s["states"].get("e2") == co.RESTORING), None)
    return i_e2_on is not None and i_restore is not None and i_e2_on < i_restore


def _ordering_detail(trace: list[dict[str, Any]]) -> str:
    i_e2_on = next((i for i, s in enumerate(trace)
                    if s["eff"].get("e2") == "v2"), None)
    i_restore = next((i for i, s in enumerate(trace)
                      if s["states"].get("e1") == co.RESTORING
                      or s["states"].get("e2") == co.RESTORING), None)
    return f"i_e2_on={i_e2_on} i_restore={i_restore} trace_len={len(trace)}"


# ------------------------------------------------------------ 主入口

def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="dedup-gray-check-"))
    print(f"灰度门槛离线验证（本地 SQLite + 子进程入口，无外部依赖）")
    print(f"工作目录: {work}")
    print(f"命令预算: 80 秒（脚本内部截止 {DEADLINE - START_TS:.0f}s）")

    inprocess_checks(work)

    # 放行 / 熔断两个子场景各自独立库、独立进程组，互不影响
    pass_work = work / "pass"
    pass_work.mkdir(exist_ok=True)
    pass_scenario(pass_work)

    fuse_work = work / "fuse"
    fuse_work.mkdir(exist_ok=True)
    fuse_scenario(fuse_work)

    elapsed = time.time() - START_TS
    failed = [n for n, ok, _ in results if not ok]
    print("\n" + "=" * 64)
    print(f"灰度验证汇总：共 {len(results)} 项检查，通过 "
          f"{len(results) - len(failed)} 项，失败 {len(failed)} 项，"
          f"耗时 {elapsed:.1f}s")
    if failed:
        print("失败项:")
        for n, _, detail in results:
            if not _:
                print(f"  - {n} {detail}")
        print(f"\n现场目录: {work}")
        return 1
    print("放行（采满无触线 -> 逐批 DONE）✅")
    print("熔断（触线 -> 停放行 -> 当前批启用后恢复发布前版本）✅")
    print("重启持久化（发布器/入口重启后样本、边界、回退决定有效）✅")
    print("全部通过 ✅")
    return 0


if __name__ == "__main__":
    sys.exit(main())
