#!/usr/bin/env python3
"""端到端测试：离线并行发布、重启续跑与回退冲突。

覆盖需求：
1. 入口不重叠的计划并行；一个计划卡在离线入口时，另一个照样跑完；
2. 查看/暂停/恢复/回退按计划操作，批次门控照旧，暂停/回退等已开始批次
   收尾，回退只恢复本计划实际切换过的入口，未开始批次不启动；
3. 新建/回退与在途计划抢同一入口整单拒绝，不留部分占用或切换；
4. 旧计划要回退的入口被后续计划实际切换过（即使版本变回去了）也整单拒绝；
5. 发布器/入口重启后各自继续处理在途任务；迟到旧任务（编号围栏）不能
   覆盖后续操作的生效版本。

运行（在项目根目录）：
    python tests/parallel_e2e_test.py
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
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from dedup import coordinator as co  # noqa: E402
from dedup import db as dbmod  # noqa: E402
from dedup import store  # noqa: E402

PYTHON = sys.executable
DEADLINE = time.time() + 72  # 留 8 秒余量给 80 秒要求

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
    def __init__(self, name: str, cmd: list[str], log_dir: Path,
                 env: dict | None = None):
        self.name = name
        self.log = tempfile.NamedTemporaryFile(
            mode="w", suffix=f".{name}.log", delete=False, dir=str(log_dir))
        full_env = dict(os.environ)
        if env:
            full_env.update(env)
        self.p = subprocess.Popen(
            cmd, cwd=str(ROOT), stdout=self.log,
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


def http_get(port: int, path: str) -> dict:
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        c.request("GET", path)
        return json.loads(c.getresponse().read())
    finally:
        c.close()


def cli(db: Path, *args: str) -> tuple[int, str]:
    p = subprocess.run(
        [PYTHON, "-m", "dedup.cli", "--db", str(db), *args],
        cwd=str(ROOT), capture_output=True, text=True, timeout=20)
    return p.returncode, (p.stdout + p.stderr).strip()


def start_publisher(db: Path) -> Proc:
    return Proc("publisher",
                [PYTHON, "-m", "dedup.publisher", "--db", str(db)], work)


def start_entry(db: Path, entry_id: str, port: int,
                backfill_delay: float = 0.0) -> Proc:
    env = {"DEDUP_BACKFILL_DELAY": str(backfill_delay)} if backfill_delay \
        else None
    return Proc(f"entry-{entry_id}",
                [PYTHON, "-m", "dedup.entry", "--db", str(db),
                 "--id", entry_id, "--rule", "v1", "--window", "5",
                 "--port", str(port)], work, env=env)


def effective(conn: sqlite3.Connection, entry_id: str) -> str:
    return conn.execute(
        "SELECT effective_version FROM entries WHERE entry_id=?",
        (entry_id,)).fetchone()[0]


def plan_by_id(conn: sqlite3.Connection, plan_id: str) -> dict:
    return co.get_plan(conn, plan_id)


def plan_state(conn: sqlite3.Connection, plan_id: str) -> str:
    return plan_by_id(conn, plan_id)["state"]


def entry_state(conn: sqlite3.Connection, plan_id: str,
                entry_id: str) -> str:
    return conn.execute(
        "SELECT state FROM plan_entries WHERE plan_id=? AND entry_id=?",
        (plan_id, entry_id)).fetchone()[0]


def create_plan_named(db: Path, work: Path, name: str, rule: str,
                      batches: list[list[str]]) -> tuple[int, str, Path]:
    bf = work / f"{name}.json"
    bf.write_text(json.dumps(batches), encoding="utf-8")
    rc, out = cli(db, "create-plan", "--rule", rule, "--batches", str(bf))
    return rc, out, bf


def snapshot_counts(conn: sqlite3.Connection) -> tuple[int, int]:
    plans = conn.execute("SELECT COUNT(*) FROM plans").fetchone()[0]
    tasks = conn.execute("SELECT COUNT(*) FROM entry_tasks").fetchone()[0]
    return plans, tasks


def main() -> int:
    global work
    work = Path(tempfile.mkdtemp(prefix="dedup-parallel-"))
    db = work / "state.db"
    print(f"工作目录: {work}")

    # ---- 规则：v1 初始，v2/v3/v4 三个发布目标
    for ver, attrs in (("v1", "source,biz_id"), ("v2", "biz_id"),
                      ("v3", "tenant,biz_id"), ("v4", "biz_id,source")):
        rc, out = cli(db, "add-rule", "--version", ver, "--attrs", attrs)
        check(f"注册规则 {ver}", rc == 0, out)

    entries = ("e1", "e2", "e3", "e4", "e5", "e6")
    ports = {eid: free_port() for eid in entries}
    procs: dict[str, Proc] = {}
    pub_holder: dict[str, Proc] = {"p": start_publisher(db)}
    try:
        for eid in entries:
            delay = 0.5 if eid == "e2" else 0.0
            procs[eid] = start_entry(db, eid, ports[eid],
                                     backfill_delay=delay)
        for eid in entries:
            ok = wait_for(f"entry {eid} 就绪",
                          lambda pt=ports[eid]: http_get(pt, "/health").get(
                              "effective_version") == "v1")
            check(f"入口 {eid} 启动并按 v1 生效", ok)

        conn = dbmod.connect(db)
        try:
            _run_scenarios(conn, db, work, procs, ports, pub_holder)
        finally:
            conn.close()
    finally:
        # 任何异常/断言失败都保证回收进程，不留孤儿
        for p in procs.values():
            p.stop()
        pub_holder["p"].stop()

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


def _run_scenarios(conn: sqlite3.Connection, db: Path, work: Path,
                   procs: dict[str, Proc], ports: dict[str, int],
                   pub_holder: dict[str, Proc]) -> None:
    """全部场景；进程生命周期由 main 的 try/finally 兜底。

    重启发布器时替换 pub_holder 中的句柄，最终由 main 统一回收。
    """

    # ---------------- 1. 离线并行：互不重叠，一个卡死另一个跑完
    section("1. 并行计划：B 卡在离线入口 e2，A 不受影响照常 DONE")
    # 计划 A：e1 -> e3，单入口批次，目标 v2。先暂停住，制造确定的并存窗口。
    rc, out, bf_a = create_plan_named(db, work, "planA", "v2",
                                      [["e1"], ["e3"]])
    check("创建计划 A（e1,e3 -> v2）", rc == 0, out)
    plan_a = json.loads(out)["plan_id"]
    rc, out = cli(db, "pause", "--plan", plan_a)
    check("先暂停 A，保证两个计划的在途并存窗口确定", rc == 0, out)

    # 先停掉 e2，再建计划 B（e2 -> e4,e5），B 的第一批永远等不到入口
    procs["e2"].stop()
    check("e2 已离线", not procs["e2"].alive())
    rc, out, bf_b = create_plan_named(db, work, "planB", "v3",
                                      [["e2"], ["e4", "e5"]])
    check("创建计划 B（e2,e4,e5 -> v3），与 A 入口不重叠可并行",
          rc == 0, out)
    plan_b = json.loads(out)["plan_id"]
    plans = co.active_plans(conn)
    check("两个计划同时在途", len(plans) == 2
          and {p["plan_id"] for p in plans} == {plan_a, plan_b},
          str([p["plan_id"] for p in plans]))

    # 恢复 A：B 被离线 e2 卡住，A 不受影响独立跑完
    rc, out = cli(db, "resume", "--plan", plan_a)
    check("恢复 A，与卡住的 B 并行推进", rc == 0, out)

    # A 不受 e2 离线影响，跑完
    ok = wait_for("计划 A 完成",
                  lambda: plan_state(conn, plan_a) == co.DONE, timeout=15)
    check("计划 A 在 B 卡住期间照常 DONE", ok,
          f"A={plan_state(conn, plan_a)} B={plan_state(conn, plan_b)}")
    check("A 的入口实际生效 v2",
          effective(conn, "e1") == "v2" and effective(conn, "e3") == "v2")
    # B 被离线的 e2 卡住：e2 仍 v1，后续批次 e4,e5 永不开始
    time.sleep(0.6)
    check("计划 B 卡在第一批（e2 仍 v1、状态 SWITCHING）",
          effective(conn, "e2") == "v1"
          and entry_state(conn, plan_b, "e2") == co.SWITCHING,
          f"e2={effective(conn, 'e2')}")
    check("B 的未开始批次保持 PENDING 且入口未动（e4,e5 仍 v1）",
          all(entry_state(conn, plan_b, e) == co.PENDING
              for e in ("e4", "e5"))
          and all(effective(conn, e) == "v1" for e in ("e4", "e5")))
    check("B 仍在途（RUNNING）", plan_state(conn, plan_b) == co.RUNNING)

    # ---------------- 2. 按计划暂停/恢复，互不干扰
    section("2. 按计划暂停/恢复：暂停 B 不影响在途计划，恢复后继续门控")
    # 此时 B 已无其他在途冲突，暂停 B（SWITCHING 的 e2 允许“收尾”语义保留）
    rc, out = cli(db, "pause", "--plan", plan_b)
    check("按计划 ID 暂停 B", rc == 0
          and plan_state(conn, plan_b) == co.PAUSED, out)
    # 再起一个不重叠的计划 C（e6 -> v4），验证 B 暂停不阻塞别人
    rc, out, _ = create_plan_named(db, work, "planC", "v4", [["e6"]])
    check("B 暂停期间，不重叠的计划 C 可创建并推进", rc == 0, out)
    plan_c = json.loads(out)["plan_id"]
    ok = wait_for("计划 C 完成",
                  lambda: plan_state(conn, plan_c) == co.DONE, timeout=10)
    check("计划 C 独立 DONE，e6 生效 v4",
          ok and effective(conn, "e6") == "v4")
    # 恢复 B：e2 仍离线，状态保持 PAUSED 等待，入口仍不动
    rc, out = cli(db, "resume", "--plan", plan_b)
    check("按计划 ID 恢复 B", rc == 0
          and plan_state(conn, plan_b) == co.RUNNING, out)
    time.sleep(0.4)
    check("恢复后 e2 离线期间 B 仍不推进（e2 仍 v1）",
          effective(conn, "e2") == "v1")

    # ---------------- 3. 冲突整单拒绝（建单抢占）
    section("3. 新建计划与在途计划抢同一入口：整单拒绝，无部分占用")
    before = snapshot_counts(conn)
    rc, out, _ = create_plan_named(db, work, "planD", "v2",
                                   [["e2"], ["e1"]])
    check("抢占在途入口 e2/e1 的建单被拒绝", rc != 0 and "rejected" in out,
          out)
    after = snapshot_counts(conn)
    check("拒绝后 plans/entry_tasks 数量不变（无部分占用、无任务下发）",
          before == after, f"before={before} after={after}")
    # 与 B 部分重叠也整单拒绝（即使另一些入口空闲）
    rc, out, _ = create_plan_named(db, work, "planD2", "v2",
                                   [["e2"], ["e6"]])
    check("仅部分入口重叠也整单拒绝", rc != 0 and "rejected" in out, out)
    check("计划 B 仍在途未受影响", plan_state(conn, plan_b) == co.RUNNING)

    # ---------------- 4. 重启续跑（发布器 + 入口）
    section("4. 重启：发布器与 e2 重启后 B 从台账断点继续到 DONE")
    pub_holder["p"].stop()
    check("发布器被 kill", not pub_holder["p"].alive())
    time.sleep(0.4)
    held = effective(conn, "e2") == "v1"
    check("发布器停止期间状态不自行推进", held)
    # 重启 e2：回填进度与任务台账都在 SQLite，从断点续跑
    procs["e2"] = start_entry(db, "e2", ports["e2"], backfill_delay=0.5)
    ok = wait_for("e2 重启就绪",
                  lambda: http_get(ports["e2"], "/health").get(
                      "effective_version") in ("v1", "v3"))
    check("e2 重启后注册成功并沿用库中状态", ok)
    # 发布器离线时入口仍会自行执行台账任务（e2 先切到 v3）
    ok = wait_for("e2 离线重启后实际切换到 v3",
                  lambda: effective(conn, "e2") == "v3", timeout=15)
    check("入口不依赖发布器在线即可执行在途切换任务", ok,
          f"e2={effective(conn, 'e2')}")
    # 重启发布器，继续推进 B 的后续批次（替换句柄，最终统一回收）
    pub_holder["p"] = start_publisher(db)
    ok = wait_for("计划 B 恢复推进并 DONE",
                  lambda: plan_state(conn, plan_b) == co.DONE, timeout=20)
    check("发布器重启后 B 继续按门控推进至 DONE", ok,
          f"B={plan_state(conn, plan_b)}")
    check("B 全部入口实际生效 v3",
          all(effective(conn, x) == "v3" for x in ("e2", "e4", "e5")))

    # ---------------- 5. 回退冲突：在途抢占 + 后续计划已切换
    section("5. 回退冲突：抢占整单拒绝；后续计划实际切换过也整单拒绝")
    # 5.1 造一个在途计划 E 占用 e3（先停 e3 制造长尾），再回退已 DONE 的 A
    procs["e3"].stop()
    rc, out, _ = create_plan_named(db, work, "planE", "v4", [["e3"]])
    check("创建在途计划 E（e3 -> v4，e3 离线故卡住）", rc == 0, out)
    plan_e = next(p["plan_id"] for p in co.active_plans(conn))
    time.sleep(0.4)
    check("E 卡在离线 e3（仍在途）",
          plan_state(conn, plan_e) == co.RUNNING
          and entry_state(conn, plan_e, "e3") == co.SWITCHING)
    rc, out = cli(db, "rollback", "--plan", plan_a)
    check("回退 A 与在途 E 抢 e3 -> 整单拒绝",
          rc != 0 and "rejected" in out, out)
    check("被拒绝的回退不改变 A 的 DONE 状态与入口版本",
          plan_state(conn, plan_a) == co.DONE
          and effective(conn, "e1") == "v2"
          and effective(conn, "e3") == "v2", out)

    # 5.2 让 E 跑完，再建 F 把 e1 实际切到 v4，然后验证 A 的回退被拒
    procs["e3"] = start_entry(db, "e3", ports["e3"])
    ok = wait_for("计划 E DONE",
                  lambda: plan_state(conn, plan_e) == co.DONE, timeout=15)
    check("E 恢复后 DONE，e3 生效 v4",
          ok and effective(conn, "e3") == "v4")
    rc, out, _ = create_plan_named(db, work, "planF", "v4", [["e1"]])
    check("创建计划 F（e1 -> v4）", rc == 0, out)
    plan_f = co.active_plan(conn)["plan_id"]
    ok = wait_for("F DONE 且 e1 实际切换",
                  lambda: plan_state(conn, plan_f) == co.DONE
                  and effective(conn, "e1") == "v4", timeout=10)
    check("后续计划 F 已实际切换 e1", ok)
    # 即使把 e1 手动“变回 v2”（版本字符串相同），A 的回退仍须被拒
    conn.execute("UPDATE entries SET effective_version='v2' WHERE entry_id='e1'")
    check("手动把 e1 版本改回 v2（模拟版本恰好相同）",
          effective(conn, "e1") == "v2")
    rc, out = cli(db, "rollback", "--plan", plan_a)
    check("e1 被后续计划实际切换过，即使版本变回去 A 的回退仍整单拒绝",
          rc != 0 and "rejected" in out, out)
    check("拒绝后 A 仍 DONE、e1 维持当前版本",
          plan_state(conn, plan_a) == co.DONE
          and effective(conn, "e1") == "v2")

    # ---------------- 6. 正常回退：只恢复本计划实际切换过的入口
    section("6. 正常回退：仅本计划 SWITCHED 的入口回到各自基线")
    # F 只切换过 e1（基线 v2），回退 F 应恢复 e1 -> v2，不碰其他入口
    others_before = {e: effective(conn, e) for e in
                     ("e2", "e3", "e4", "e5", "e6")}
    rc, out = cli(db, "rollback", "--plan", plan_f)
    check("F 回退受理", rc == 0, out)
    ok = wait_for("F 回退完成",
                  lambda: plan_state(conn, plan_f) == co.ROLLED_BACK,
                  timeout=10)
    check("F 回退 ROLLED_BACK，e1 恢复到基线 v2",
          ok and effective(conn, "e1") == "v2",
          f"F={plan_state(conn, plan_f)} e1={effective(conn, 'e1')}")
    check("回退只动本计划入口，其他入口版本不变",
          all(effective(conn, e) == others_before[e]
              for e in others_before),
          f"{others_before}")
    progress = next(p for p in co.plan_progress_all(conn)
                    if p["plan_id"] == plan_f)
    check("F 的 e1 为 RESTORED",
          progress["entries"][0]["state"] == co.RESTORED)

    # 未开始批次不启动：回退一个暂停在第一批之后的计划
    rc, out, _ = create_plan_named(db, work, "planG", "v3",
                                   [["e6"], ["e1"]])
    check("创建计划 G（e6 -> e1，目标 v3）", rc == 0, out)
    plan_g = co.active_plan(conn)["plan_id"]
    ok = wait_for("G 第一批 e6 切到 v3",
                  lambda: effective(conn, "e6") == "v3", timeout=10)
    check("G 第一批完成后暂停", ok and (
        cli(db, "pause", "--plan", plan_g)[0] == 0))
    wait_for("G 进入 PAUSED",
             lambda: plan_state(conn, plan_g) == co.PAUSED)
    rc, out = cli(db, "rollback", "--plan", plan_g)
    check("暂停后回退 G 受理", rc == 0, out)
    ok = wait_for("G 回退完成",
                  lambda: plan_state(conn, plan_g) == co.ROLLED_BACK,
                  timeout=10)
    check("G 回退：e6 恢复基线 v4，未开始的 e1 不启动",
          ok and effective(conn, "e6") == "v4"
          and entry_state(conn, plan_g, "e1") == co.PENDING
          and effective(conn, "e1") == "v2",
          f"e6={effective(conn,'e6')} e1={effective(conn,'e1')}")

    # ---------------- 7. 编号围栏：迟到旧任务不能覆盖生效版本
    section("7. 围栏：迟到的旧任务标记 STALE，不覆盖后续生效版本")
    # e1 当前 v2，applied_task_id 是已应用的最大任务编号
    applied = conn.execute(
        "SELECT applied_task_id FROM entries WHERE entry_id='e1'"
    ).fetchone()[0]
    check("e1 已应用过台账任务（围栏基线 > 0）", applied > 0, f"applied={applied}")
    # 构造“迟到的旧任务”：取一条已应用的旧任务重置为 PENDING，
    # 其编号 <= applied_task_id，重启后必须被判为 STALE 而不是重新落地
    stale_id = conn.execute(
        "SELECT MAX(task_id) FROM entry_tasks WHERE entry_id='e1'"
    ).fetchone()[0]
    conn.execute(
        "UPDATE entry_tasks SET status=? WHERE task_id=?",
        (co.TASK_PENDING, stale_id))
    ver_before = effective(conn, "e1")
    # 重启 e1 让它重新扫描台账
    procs["e1"].stop()
    procs["e1"] = start_entry(db, "e1", ports["e1"])
    ok = wait_for("迟到任务被标记 STALE", lambda: conn.execute(
        "SELECT status FROM entry_tasks WHERE task_id=?",
        (stale_id,)).fetchone()[0] == co.TASK_STALE, timeout=10)
    check("迟到旧任务被识别为 STALE", ok)
    check("生效版本未被旧任务覆盖（e1 仍为 v2）",
          effective(conn, "e1") == ver_before == "v2",
          f"e1={effective(conn, 'e1')}")
    # 正常的新任务仍可应用（编号大于 applied_task_id）
    rc, out, _ = create_plan_named(db, work, "planH", "v3", [["e1"]])
    check("围栏后新计划 H 可正常创建", rc == 0, out)
    plan_h = co.active_plan(conn)["plan_id"]
    ok = wait_for("H DONE 且 e1 生效 v3",
                  lambda: plan_state(conn, plan_h) == co.DONE
                  and effective(conn, "e1") == "v3", timeout=10)
    check("新任务编号更大，正常应用，e1 生效 v3", ok)

    # ---------------- 8. 查看：多计划进度与入口实际版本
    section("8. 查看：status/list-plans 展示并行计划与实际版本")
    rc, out = cli(db, "list-plans")
    readable = rc == 0 and all(p in out for p in
                               (plan_a, plan_b, plan_f, plan_g))
    check("list-plans 列出全部计划", readable, out[:300])
    rc, out = cli(db, "status")
    check("status 含入口实际版本与全部计划进度",
          rc == 0 and "effective_version" in out and "plans" in out,
          out[:300])
    all_progress = co.plan_progress_all(conn)
    inserted = {plan_a, plan_b, plan_c, plan_e, plan_f, plan_g, plan_h}
    check("进度接口返回全部已建计划且带每个入口 actual_version",
          {p["plan_id"] for p in all_progress} == inserted
          and all("actual_version" in e for p in all_progress
                  for e in p["entries"]),
          f"got={len(all_progress)}")


if __name__ == "__main__":
    start_ts = time.time()
    try:
        sys.exit(main())
    finally:
        if time.time() > DEADLINE:
            print(f"\n超时告警：测试耗时 {time.time() - start_ts:.1f}s",
                  file=sys.stderr)
