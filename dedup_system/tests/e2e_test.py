#!/usr/bin/env python3
"""端到端测试：跨批发布 + 暂停时回退 + 故障恢复。

运行（在项目根目录）：
    python tests/e2e_test.py
要求 80 秒内完成；全部通过退出码 0，任一失败退出码 1。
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

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from dedup import coordinator as co  # noqa: E402
from dedup import db as dbmod  # noqa: E402
from dedup import store  # noqa: E402

PYTHON = sys.executable
DEADLINE = time.time() + 70  # 留 10 秒余量给 80 秒要求

results: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    results.append((name, bool(cond), detail))
    flag = "PASS" if cond else "FAIL"
    print(f"  [{flag}] {name}" + (f" -- {detail}" if detail and not cond
                                  else ""))


def section(title: str) -> None:
    print(f"\n=== {title} ===")


# ------------------------------------------------------------ 进程与 HTTP

def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Proc:
    def __init__(self, name: str, cmd: list[str], run_cwd: Path,
                 log_dir: Path, env: dict | None = None):
        self.name = name
        self.log = tempfile.NamedTemporaryFile(
            mode="w", suffix=f".{name}.log", delete=False, dir=str(log_dir))
        full_env = dict(os.environ)
        if env:
            full_env.update(env)
        self.p = subprocess.Popen(
            cmd, cwd=str(run_cwd), stdout=self.log,
            stderr=subprocess.STDOUT, env=full_env)

    def alive(self) -> bool:
        return self.p.poll() is None

    def stop(self) -> None:
        if self.alive():
            self.p.terminate()
            try:
                self.p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.p.kill()

    def tail(self) -> str:
        self.log.flush()
        try:
            return Path(self.log.name).read_text()[-800:]
        except OSError:
            return ""


def wait_for(desc: str, predicate, timeout: float = 15.0,
             interval: float = 0.1) -> bool:
    end = min(time.time() + timeout, DEADLINE - 1)
    while time.time() < end:
        try:
            if predicate():
                return True
        except Exception:
            pass
        time.sleep(interval)
    return predicate() if time.time() < DEADLINE - 1 else False


def http_post(port: int, path: str, payload: dict) -> dict:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request("POST", path, json.dumps(payload),
                     {"Content-Type": "application/json"})
        resp = conn.getresponse()
        return json.loads(resp.read())
    finally:
        conn.close()


def http_get(port: int, path: str) -> dict:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request("GET", path)
        resp = conn.getresponse()
        return json.loads(resp.read())
    finally:
        conn.close()


def cli(work: Path, db: Path, *args: str) -> tuple[int, str]:
    p = subprocess.run(
        [PYTHON, "-m", "dedup.cli", "--db", str(db), *args],
        cwd=str(ROOT), capture_output=True, text=True, timeout=20)
    return p.returncode, (p.stdout + p.stderr).strip()


def start_publisher(work: Path, db: Path) -> Proc:
    return Proc("publisher",
                [PYTHON, "-m", "dedup.publisher", "--db", str(db)],
                ROOT, work)


def start_entry(work: Path, db: Path, entry_id: str, port: int,
                rule: str = "v1", window: int = 5,
                backfill_delay: float = 0.0) -> Proc:
    env = {"DEDUP_BACKFILL_DELAY": str(backfill_delay)} if backfill_delay \
        else None
    return Proc(f"entry-{entry_id}",
                [PYTHON, "-m", "dedup.entry", "--db", str(db),
                 "--id", entry_id, "--rule", rule, "--window", str(window),
                 "--port", str(port)],
                ROOT, work, env=env)


def msg(biz: str, source: str = "kafka-a", mid: str | None = None) -> dict:
    return {"id": mid or f"id-{source}-{biz}",
            "attrs": {"source": source, "biz_id": biz}}


def direct_ingest(db: Path, entry_id: str, message: dict,
                  window: int = 5) -> dict:
    """入口停用时的接入通道：直接走同一套 store.ingest 逻辑。"""
    conn = dbmod.connect(db)
    try:
        return store.ingest(conn, entry_id, message, window)
    finally:
        conn.close()


def effective(conn: sqlite3.Connection, entry_id: str) -> str:
    return conn.execute(
        "SELECT effective_version FROM entries WHERE entry_id=?",
        (entry_id,)).fetchone()[0]


def plan_state(conn: sqlite3.Connection) -> str:
    return conn.execute(
        "SELECT state FROM plans ORDER BY created_at DESC LIMIT 1"
    ).fetchone()[0]


def plan_entry_states(conn: sqlite3.Connection, plan_id: str) -> dict[str, str]:
    rows = conn.execute(
        "SELECT entry_id, state FROM plan_entries WHERE plan_id=?"
        " ORDER BY entry_id", (plan_id,)).fetchall()
    return dict(rows)


class StateSampler:
    """独立连接高频采样计划内各入口状态，留下完整状态轨迹用于门控断言。"""

    def __init__(self, db_path: Path, plan_id: str, interval: float = 0.01):
        self._conn = dbmod.connect(db_path)
        self.plan_id = plan_id
        self.interval = interval
        self.trace: list[dict[str, str]] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.trace.append(
                    plan_entry_states(self._conn, self.plan_id))
            except sqlite3.Error:
                pass
            self._stop.wait(self.interval)

    def start(self) -> "StateSampler":
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=2)
        self._conn.close()


# ------------------------------------------------------------ 测试主体

def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="dedup-e2e-"))
    db = work / "state.db"
    print(f"工作目录: {work}")

    fixture = json.loads((ROOT / "tests" / "fixtures"
                          / "messages.json").read_text(encoding="utf-8"))
    window_n = fixture["window_n"]

    rc, out = cli(work, db, "init")
    check("数据库初始化", rc == 0, out)
    rc, out = cli(work, db, "add-rule", "--version", "v1",
                  "--attrs", "source,biz_id")
    check("注册规则 v1(source,biz_id)", rc == 0, out)
    rc, out = cli(work, db, "add-rule", "--version", "v2",
                  "--attrs", "biz_id")
    check("注册规则 v2(biz_id)", rc == 0, out)

    ports = {eid: free_port() for eid in ("e1", "e2", "e3", "e4")}
    procs: dict[str, Proc] = {}
    publisher = start_publisher(work, db)
    for eid, port in ports.items():
        # e2 带回填延迟，保证 SWITCHING 收尾窗口在测试中稳定可观察；
        # 回填进度持久化在 SQLite，重启后从断点继续
        delay = 0.5 if eid == "e2" else 0.0
        p = start_entry(work, db, eid, port, rule="v1", window=window_n,
                        backfill_delay=delay)
        procs[eid] = p
    for eid, port in ports.items():
        ok = wait_for(f"entry {eid} 就绪",
                      lambda pt=port: http_get(pt, "/health").get(
                          "effective_version") == "v1")
        check(f"入口 {eid} 启动并按 v1 生效", ok)

    conn = dbmod.connect(db)

    # ---------------- 1. 基础判重：上游重试、多来源同标识
    section("1. 基础判重（v1: source+biz_id）")
    r1 = http_post(ports["e1"], "/ingest", msg("order-100", "kafka-a"))
    r2 = http_post(ports["e1"], "/ingest", msg("order-100", "kafka-a"))
    check("首次接纳并返回实际规则版本 v1",
          r1.get("accepted") is True and r1.get("version") == "v1", str(r1))
    check("上游重复投递被拦截且不占窗口",
          r2.get("accepted") is False and r2.get("version") == "v1", str(r2))
    r3 = http_post(ports["e1"], "/ingest", msg("order-100", "kafka-b"))
    check("不同来源相同 biz_id 在 v1 下接纳",
          r3.get("accepted") is True, str(r3))
    check("重复消息未占用窗口（窗口内仍为 2 条）",
          store.window_size(conn, "e1") == 2)

    # 用交付夹具回放一遍
    for m in fixture["messages"][:3]:
        http_post(ports["e4"], "/ingest", m)
    check("夹具回放：完全相同的重试被拦截",
          store.window_size(conn, "e4") == 2)

    # ---------------- 2. 跨批发布
    section("2. 跨批发布（批次 [e1] -> [e2,e3] -> [e4]，目标 v2）")
    batch_file = work / "batches.json"
    batch_file.write_text(json.dumps([["e1"], ["e2", "e3"], ["e4"]]),
                          encoding="utf-8")
    rc, out = cli(work, db, "create-plan", "--rule", "v2",
                  "--batches", str(batch_file))
    check("创建发布计划", rc == 0, out)
    plan_id = co.active_plan(conn)["plan_id"]
    sampler = StateSampler(db, plan_id).start()

    ok = wait_for("第一批切换", lambda: effective(conn, "e1") == "v2")
    check("第一批 e1 实际启用 v2", ok)
    ok = wait_for("第二批切换",
                  lambda: effective(conn, "e2") == "v2"
                  and effective(conn, "e3") == "v2")
    check("第二批 e2,e3 启用 v2", ok)
    ok = wait_for("第三批切换", lambda: effective(conn, "e4") == "v2")
    check("第三批 e4 启用 v2", ok)
    ok = wait_for("计划完成", lambda: plan_state(conn) == co.DONE)
    check("全部批次完成后计划 DONE", ok,
          f"state={plan_state(conn)}")
    sampler.stop()

    # 基于完整状态轨迹做确定性门控校验（不依赖固定 sleep）
    order = [co.PENDING, co.SWITCHING, co.SWITCHED]
    monotonic_ok = all(
        all(order.index(snap[e]) >= order.index(prev[e])
            for snap, prev in zip(sampler.trace[1:], sampler.trace[:-1]))
        for e in ("e1", "e2", "e3", "e4")
    )
    check("每个入口状态只沿 PENDING->SWITCHING->SWITCHED 单调推进",
          monotonic_ok)
    gate1 = all(
        not (snap["e2"] in (co.SWITCHING, co.SWITCHED)
             or snap["e3"] in (co.SWITCHING, co.SWITCHED))
        or snap["e1"] == co.SWITCHED
        for snap in sampler.trace
    )
    check("门控1：第一批全部 SWITCHED 前第二批不得开始", gate1)
    gate2 = all(
        snap["e4"] not in (co.SWITCHING, co.SWITCHED)
        or (snap["e2"] == co.SWITCHED and snap["e3"] == co.SWITCHED)
        for snap in sampler.trace
    )
    check("门控2：第二批全部 SWITCHED 前第三批不得开始", gate2)
    first_switched = {
        e: next(i for i, snap in enumerate(sampler.trace)
                if snap[e] == co.SWITCHED)
        for e in ("e1", "e2", "e3", "e4")
    }
    check("实际切换顺序符合批次门控（批次1 < 批次2 < 批次3）",
          first_switched["e1"] < min(first_switched["e2"],
                                     first_switched["e3"])
          and max(first_switched["e2"], first_switched["e3"])
          < first_switched["e4"],
          str(first_switched))

    # v2 下 biz_id 单独成键：跨来源同标识现在应判重
    r4 = http_post(ports["e1"], "/ingest", msg("order-100", "kafka-c"))
    check("v2 下不同来源相同 biz_id 被拦截",
          r4.get("accepted") is False and r4.get("version") == "v2", str(r4))
    r5 = http_post(ports["e1"], "/ingest", msg("order-999", "kafka-a"))
    check("新 biz_id 正常接纳并返回 v2",
          r5.get("accepted") is True and r5.get("version") == "v2", str(r5))

    # ---------------- 3. 暂停时回退（含正在收尾的批次）
    section("3. 暂停发布并回退（第二批收尾中受理回退）")
    # 先让 e2 产生一些 v2 时代消息，回退后它们仍须参与判重
    for biz in ("rb-1", "rb-2"):
        http_post(ports["e2"], "/ingest", msg(biz, "kafka-a"))

    batch_file2 = work / "batches2.json"
    # 额外规则 v3，仅用于制造一次新发布
    rc, out = cli(work, db, "add-rule", "--version", "v3",
                  "--attrs", "tenant,biz_id")
    check("注册规则 v3(tenant,biz_id)", rc == 0, out)
    batch_file2.write_text(json.dumps([["e1"], ["e2", "e3"], ["e4"]]),
                           encoding="utf-8")
    rc, out = cli(work, db, "create-plan", "--rule", "v3",
                  "--batches", str(batch_file2))
    check("创建第二个发布计划（目标 v3）", rc == 0, out)
    ok = wait_for("v3 第一批完成", lambda: effective(conn, "e1") == "v3")
    check("第一批 e1 启用 v3", ok)

    rc, out = cli(work, db, "pause")
    check("暂停确认", rc == 0 and co.active_plan(conn)["state"] == co.PAUSED,
          out)
    # 语义：只允许已开始的批次收尾，新批次永远不开始。
    # 观察一段时间后，尚未开始的批次入口仍停留在 PENDING / 旧版本。
    snapshot = plan_entry_states(conn, co.active_plan(conn)["plan_id"])
    time.sleep(0.5)
    later = plan_entry_states(conn, co.active_plan(conn)["plan_id"])
    not_started = [e for e, s in snapshot.items() if s == co.PENDING]
    check("暂停后剩余批次保持未开始（PENDING 入口不再推进）",
          all(later[e] == co.PENDING for e in not_started)
          and all(effective(conn, e) == "v2" for e in not_started),
          f"snapshot={snapshot} later={later}")

    rc, out = cli(work, db, "rollback")
    check("暂停后受理回退", rc == 0, out)
    ok = wait_for("回退完成", lambda: plan_state(conn) == co.ROLLED_BACK)
    check("所有实际切换过的入口恢复发布前版本（e1 回到 v2）",
          ok and effective(conn, "e1") == "v2",
          f"state={plan_state(conn)} e1={effective(conn, 'e1')}")
    check("未开始批次的入口始终未动（e2,e3,e4 仍为 v2）",
          all(effective(conn, x) == "v2" for x in ("e2", "e3", "e4")))

    # 回退后 v2 时代接纳的消息继续参与判重
    r6 = http_post(ports["e2"], "/ingest", msg("rb-1", "kafka-z"))
    check("升级期间接纳的消息回退后仍参与判重（v2 只看 biz_id）",
          r6.get("accepted") is False and r6.get("version") == "v2", str(r6))

    # ---------------- 4. 暂停 -> 恢复，按原顺序推进
    section("4. 暂停后恢复发布，按原批次顺序继续推进")
    rc, out = cli(work, db, "create-plan", "--rule", "v3",
                  "--batches", str(batch_file2))
    check("创建发布计划（目标 v3）", rc == 0, out)
    plan_id_r = co.active_plan(conn)["plan_id"]
    sampler_r = StateSampler(db, plan_id_r).start()
    ok = wait_for("第一批启用 v3", lambda: effective(conn, "e1") == "v3")
    check("第一批实际启用 v3", ok)
    # 暂停走独立 CLI 进程（启动需数百毫秒），若发布器仍在 tick，可能在
    # 暂停落库前就把第二批置为 SWITCHING，使“暂停时批次边界”的断言
    # 出现调度竞争。这里先停掉无状态发布器作为同步屏障：第一批的实际
    # 切换由入口自身完成，暂停 CLI 的 tick 会在 PAUSED 下核对确认 e1，
    # 且 PAUSED 状态下任何 tick 都不会启动新批次。
    publisher.stop()
    check("发布器已停止（暂停前的同步屏障）", not publisher.alive())
    rc, out = cli(work, db, "pause")
    check("第一批完成后暂停",
          rc == 0 and co.active_plan(conn)["state"] == co.PAUSED, out)
    ok = wait_for("计划进入 PAUSED",
                  lambda: co.active_plan(conn)["state"] == co.PAUSED)
    check("计划已暂停", ok)
    time.sleep(0.4)
    snap = plan_entry_states(conn, plan_id_r)
    check("暂停期间不开始新批次（e2,e3,e4 仍 PENDING）",
          all(snap[e] == co.PENDING for e in ("e2", "e3", "e4")), str(snap))
    rc, out = cli(work, db, "resume")
    check("恢复发布", rc == 0, out)
    # 恢复后重启无状态发布器，按原批次顺序把剩余批次推进到 DONE
    publisher = start_publisher(work, db)
    ok = wait_for("恢复后计划完成", lambda: plan_state(conn) == co.DONE,
                  timeout=20)
    check("恢复后按原顺序推进至 DONE", ok, f"state={plan_state(conn)}")
    sampler_r.stop()
    gate_r = all(
        (snap2["e2"] not in (co.SWITCHING, co.SWITCHED)
         or snap2["e1"] == co.SWITCHED)
        and (snap2["e4"] not in (co.SWITCHING, co.SWITCHED)
             or (snap2["e2"] == co.SWITCHED and snap2["e3"] == co.SWITCHED))
        for snap2 in sampler_r.trace
    )
    check("恢复后门控顺序保持不变", gate_r)
    check("全部入口实际生效 v3",
          all(effective(conn, x) == "v3" for x in ("e1", "e2", "e3", "e4")))

    # ---------------- 5. 发布完成后的回退
    section("5. 发布完成（DONE）后发起回退，全部入口恢复发布前版本")
    rc, out = cli(work, db, "rollback")
    check("DONE 状态可受理回退", rc == 0, out)
    ok = wait_for("回退完成", lambda: plan_state(conn) == co.ROLLED_BACK)
    check("本次发布所有切换过的入口均恢复到发布前 v2",
          ok and all(effective(conn, x) == "v2"
                     for x in ("e1", "e2", "e3", "e4")),
          f"state={plan_state(conn)}")
    progress = co.plan_progress(conn)
    check("进度可查：所有入口 RESTORED",
          progress is not None and progress["state"] == co.ROLLED_BACK
          and all(e["state"] == co.RESTORED for e in progress["entries"]))
    # 回退后不能重复回退
    rc, out = cli(work, db, "rollback")
    check("已回退计划不能再次回退", rc != 0, out)

    # ---------------- 6. 回退等待收尾批次
    section("6. 批次收尾中受理回退：先收尾再统一恢复")
    rc, out = cli(work, db, "create-plan", "--rule", "v3",
                  "--batches", str(batch_file2))
    check("创建第三个发布计划（目标 v3）", rc == 0, out)
    ok = wait_for("e1 再次启用 v3", lambda: effective(conn, "e1") == "v3")
    check("第一批完成", ok)
    # 第二批进入 SWITCHING 后立刻停掉 e2，制造“正在收尾”
    ok = wait_for("e2 进入切换中",
                  lambda: conn.execute(
                      "SELECT pe.state FROM plan_entries pe JOIN plans p"
                      " ON pe.plan_id=p.plan_id"
                      " WHERE pe.entry_id='e2' AND p.state!='DONE'"
                      " ORDER BY p.created_at DESC LIMIT 1"
                  ).fetchone()[0] == co.SWITCHING)
    check("第二批 e2 进入 SWITCHING", ok)
    procs["e2"].stop()
    rc, out = cli(work, db, "rollback")
    check("收尾中受理回退 -> ROLLING_BACK",
          rc == 0 and plan_state(conn) == co.ROLLING_BACK, out)
    # e2 停机期间持续观察：回退不能越过未收尾的批次（轮询 0.8s 取稳定结论）
    stable_deadline = time.time() + 0.8
    held = True
    while time.time() < stable_deadline:
        if plan_state(conn) != co.ROLLING_BACK \
                or effective(conn, "e2") != "v2":
            held = False
            break
        time.sleep(0.05)
    check("e2 未实际启用 v3 前回退始终不完成", held,
          f"state={plan_state(conn)} e2={effective(conn, 'e2')}")
    # 重启 e2：回填完成后先实际切到 v3（收尾），再被统一恢复回 v2；
    # backfill 进度在 SQLite 中持久化，重启从断点续跑
    procs["e2"] = start_entry(work, db, "e2", ports["e2"], rule="v1",
                              window=window_n, backfill_delay=0.5)
    # 收尾语义：e2 必须先实际启用 v3，才会被统一恢复
    ok = wait_for("e2 收尾时先实际启用 v3",
                  lambda: effective(conn, "e2") == "v3", timeout=15)
    check("收尾批次先实际切到新规则", ok,
          f"e2={effective(conn, 'e2')}")
    ok = wait_for("回退最终完成", lambda: plan_state(conn) == co.ROLLED_BACK,
                  timeout=20)
    check("收尾批次先启用新规则再恢复，回退完成",
          ok and effective(conn, "e1") == "v2"
          and effective(conn, "e2") == "v2"
          and effective(conn, "e3") == "v2"
          and effective(conn, "e4") == "v2",
          f"state={plan_state(conn)}")

    # ---------------- 7. 故障恢复
    section("7. 故障恢复：发布器重启 + 入口重启 + 停用时接入")
    rc, out = cli(work, db, "create-plan", "--rule", "v3",
                  "--batches", str(batch_file2))
    check("创建第四个发布计划", rc == 0, out)
    ok = wait_for("e1 启用 v3", lambda: effective(conn, "e1") == "v3")
    check("第一批在旧发布器下完成", ok)
    publisher.stop()
    check("发布器被 kill", not publisher.alive())
    time.sleep(0.5)
    check("发布器停止期间状态不自行推进（e2 仍 v2）",
          effective(conn, "e2") == "v2")

    # 入口 e3 停用期间消息仍可通过本地存储接入（同一 SQLite 状态）
    procs["e3"].stop()
    r7 = direct_ingest(db, "e3", msg("offline-1", "kafka-a"), window_n)
    check("入口停用时单条接入仍按实际生效规则工作",
          r7.get("accepted") is True and r7.get("version") == "v2", str(r7))
    procs["e3"] = start_entry(work, db, "e3", ports["e3"], rule="v1",
                              window=window_n)
    ok = wait_for("e3 重启就绪",
                  lambda: http_get(ports["e3"], "/health").get(
                      "effective_version") == "v2")
    check("入口重启后沿用库中实际生效版本 v2", ok)
    r8 = http_post(ports["e3"], "/ingest", msg("offline-1", "kafka-b"))
    check("重启后持久化历史继续判重（v2 只看 biz_id）",
          r8.get("accepted") is False, str(r8))

    publisher = start_publisher(work, db)
    ok = wait_for("计划在新发布器下完成",
                  lambda: plan_state(conn) == co.DONE, timeout=20)
    check("发布器重启后未完成操作继续推进至 DONE", ok,
          f"state={plan_state(conn)}")
    check("全部入口实际生效 v3",
          all(effective(conn, x) == "v3" for x in ("e1", "e2", "e3", "e4")))

    # ---------------- 8. 滑动窗口与性能约束
    section("8. 滑动窗口自然淘汰与无全窗口扫描约束")
    for i in range(window_n + 3):
        http_post(ports["e4"], "/ingest", msg(f"win-{i}", "kafka-a"))
    check("窗口自然淘汰：存量不超过 N",
          store.window_size(conn, "e4") == window_n)
    oldest = conn.execute(
        "SELECT MIN(seq), MAX(seq) FROM accepted_msgs WHERE entry_id='e4'"
    ).fetchone()
    check("最老消息已被淘汰（seq 连续推进）",
          oldest[1] - oldest[0] == window_n - 1, str(oldest))
    # 被淘汰的 win-0 重新投递应被接纳
    r9 = http_post(ports["e4"], "/ingest", msg("win-0", "kafka-a"))
    check("淘汰后的消息重新接入可接纳",
          r9.get("accepted") is True, str(r9))
    check("判重查询走覆盖索引（EXPLAIN 无全表 SCAN）",
          store.explain_uses_index(conn))
    # 切换是单行更新：plan 期间 entries 表无历史扫描路径，msg_keys 索引存在
    idx = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='index'"
        " AND tbl_name='msg_keys' ORDER BY name"
    ).fetchall()
    check("判重键索引齐备", {r[0] for r in idx} >=
          {"idx_msg_keys_lookup", "idx_msg_keys_evict"})

    # ---------------- 9. CLI 状态查询
    section("9. 运维状态查询")
    rc, out = cli(work, db, "status")
    readable = rc == 0 and "effective_version" in out and "plan" in out
    check("status 输出各入口实际版本与发布进度", readable, out[:300])
    rc, out = cli(work, db, "list-entries")
    check("list-entries 可读", rc == 0 and "e1" in out, out[:300])

    # ------------------------------------------------------------ 清理与汇总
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


if __name__ == "__main__":
    start_ts = time.time()
    try:
        sys.exit(main())
    finally:
        if time.time() > DEADLINE:
            print(f"\n超时告警：测试耗时 {time.time() - start_ts:.1f}s",
                  file=sys.stderr)
