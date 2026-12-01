#!/usr/bin/env python3
"""一条命令验证“按批准备判重索引”的三项关键语义。

运行（在项目根目录）：
    ./scripts/verify_batch_prep.sh
    或 python3 -u tests/verify_batch_prep.py

验证内容（80 秒内输出可读结果，全部通过退出码 0）：
  A. 闲置版本积累：注册 300 个从不参与发布的规则版本，分波次压测单条接入；
     每条消息最多为 3 个版本写键、绝不写闲置版本键，单条耗时不随闲置
     规则数增长（结构断言 + 耗时读数）。
  B. 准备中重启：e1 窗口 160、小分块 + 每块延迟，批次开始后按批建 v2
     索引；在游标推进到中途 kill 入口进程，确认游标已持久化，重启后
     从断点继续、最终就绪并实际切换。
  C. 回退语义：切换后第一条消息即按新规则 + 完整窗口判重（历史回填键
     生效）；准备期/升级期/DONE 后接纳的消息都有发布前规则键；回退到
     该入口发布前快照规则 v1 后，第一条消息即按 v1 + 完整窗口判重，
     升级期消息跨来源仍被判重。

所有状态在同一个 SQLite 库；发布器/入口都是真实子进程，重启走 kill。
"""
from __future__ import annotations

import http.client
import json
import os
import socket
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
from dedup.keys import make_dedup_key  # noqa: E402

PYTHON = sys.executable
START_TS = time.time()
DEADLINE = START_TS + 68  # 给 80 秒要求留余量

results: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> bool:
    results.append((name, bool(cond), detail))
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}"
          + (f" -- {detail}" if detail and not cond else ""), flush=True)
    return bool(cond)


def info(line: str) -> None:
    print(f"  · {line}", flush=True)


def section(title: str) -> None:
    print(f"\n=== {title} ===", flush=True)


def elapsed() -> float:
    return time.time() - START_TS


# ------------------------------------------------------------ 进程 / HTTP

def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Proc:
    def __init__(self, name: str, cmd: list[str], work: Path,
                 env: dict | None = None):
        self.name = name
        self.log_path = work / "logs" / f"{name}.log"
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self.log_fh = self.log_path.open("w", encoding="utf-8")
        full_env = dict(os.environ)
        if env:
            full_env.update(env)
        self.p = subprocess.Popen(
            cmd, cwd=str(ROOT), stdout=self.log_fh,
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
                self.p.wait(timeout=5)
        try:
            self.log_fh.close()
        except OSError:
            pass

    def tail(self) -> str:
        try:
            return self.log_path.read_text(encoding="utf-8")[-1200:]
        except OSError:
            return ""


def wait_for(desc: str, predicate, timeout: float = 15.0,
             interval: float = 0.02) -> bool:
    end = min(time.time() + timeout, DEADLINE - 0.5)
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


def http_health(port: int) -> dict:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request("GET", "/health")
        resp = conn.getresponse()
        return json.loads(resp.read())
    finally:
        conn.close()


def cli(db: Path, *args: str) -> tuple[int, str]:
    p = subprocess.run(
        [PYTHON, "-u", "-m", "dedup.cli", "--db", str(db), *args],
        cwd=str(ROOT), capture_output=True, text=True, timeout=25)
    return p.returncode, (p.stdout + p.stderr).strip()


def msg(biz: str, source: str = "kafka-a") -> dict:
    return {"id": f"id-{source}-{biz}",
            "attrs": {"source": source, "biz_id": biz}}


def effective(conn, entry_id: str) -> str | None:
    row = conn.execute(
        "SELECT effective_version FROM entries WHERE entry_id=?",
        (entry_id,)).fetchone()
    return row[0] if row else None


def plan_state(conn) -> str:
    return conn.execute(
        "SELECT state FROM plans ORDER BY created_at DESC LIMIT 1"
    ).fetchone()[0]


def prep_row(conn, plan_id: str, entry_id: str):
    return conn.execute(
        "SELECT last_seq, done, batch_idx FROM index_prep"
        " WHERE plan_id=? AND entry_id=? AND version='v2'",
        (plan_id, entry_id)).fetchone()


def start_entry(work: Path, db: Path, entry_id: str, port: int,
                window: int, chunk: int | None = None,
                delay: float | None = None, name: str | None = None) -> Proc:
    env: dict[str, str] = {}
    if chunk is not None:
        env["DEDUP_BACKFILL_CHUNK"] = str(chunk)
    if delay is not None:
        env["DEDUP_BACKFILL_DELAY"] = str(delay)
    return Proc(
        name or f"entry-{entry_id}",
        [PYTHON, "-u", "-m", "dedup.entry", "--db", str(db),
         "--id", entry_id, "--rule", "v1", "--window", str(window),
         "--port", str(port)],
        work, env=env or None)


# ------------------------------------------------------------ 主体

def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="dedup-verify-"))
    db = work / "verify.db"
    print(f"工作目录: {work}", flush=True)
    print(f"数据库:   {db}", flush=True)

    conn = dbmod.connect(db)
    dbmod.init_db(conn)

    # 规则：v1 只按 biz_id（回退基准，宽判重）；v2 按 source+biz_id
    # （批次目标，窄判重）。
    co.add_rule(conn, "v1", ["biz_id"])
    co.add_rule(conn, "v2", ["source", "biz_id"])

    ports = {"e1": free_port(), "e2": free_port()}
    procs: dict[str, Proc] = {}

    try:
        # ---------------- A. 闲置版本积累与单条工作量 ----------------
        section("A. 闲置规则版本积累：单条消息版本键上限与耗时")
        store.register_entry(conn, "idle-probe", "v1", 10_000_000)
        check("版本解析器在无计划时只返回生效版本",
              store.ingest_key_versions(conn, "idle-probe") == ["v1"],
              str(store.ingest_key_versions(conn, "idle-probe")))

        waves = [(0, 0), (50, 50), (150, 100), (300, 150)]
        per_msg_readings: list[tuple[int, float]] = []
        for total_idle, new_rules in waves:
            base = total_idle - new_rules
            for i in range(new_rules):
                co.add_rule(conn, f"idle-{base + i:03d}",
                            [f"attr_{base + i}"])
            n_msg = 120
            t0 = time.perf_counter()
            accepted = 0
            for i in range(n_msg):
                r = store.ingest(
                    conn, "idle-probe",
                    msg(f"probe-{total_idle}-{i}", "kafka-a"), 10_000_000)
                accepted += 1 if r["accepted"] else 0
            wave_s = time.perf_counter() - t0
            msgs_per_s = n_msg / wave_s
            per_msg_readings.append((total_idle, wave_s / n_msg * 1000))
            info(f"闲置规则累计 {total_idle:>3} 条：{n_msg} 条接入 "
                 f"{wave_s:5.2f}s（{wave_s / n_msg * 1000:6.2f} ms/条，"
                 f"{msgs_per_s:7.0f} 条/s）")
            check(f"闲置 {total_idle} 条时 {n_msg} 条全部接纳且单波 < 5s",
                  accepted == n_msg and wave_s < 5.0,
                  f"accepted={accepted} wave={wave_s:.2f}s")

        idle_rule_count = conn.execute(
            "SELECT COUNT(*) FROM rules WHERE version LIKE 'idle-%'"
        ).fetchone()[0]
        check("闲置规则版本已积累 300 个", idle_rule_count == 300,
              f"count={idle_rule_count}")
        idle_key_rows = conn.execute(
            "SELECT COUNT(*) FROM msg_keys WHERE version LIKE 'idle-%'"
        ).fetchone()[0]
        check("任何接入都不为闲置规则写判重键（0 行 idle-* 键）",
              idle_key_rows == 0, f"rows={idle_key_rows}")
        over_cap = conn.execute(
            "SELECT entry_id, seq, COUNT(DISTINCT version) c"
            " FROM msg_keys GROUP BY entry_id, seq HAVING c > 3 LIMIT 5"
        ).fetchall()
        check("每条消息（每个 seq）最多为 3 个版本写键",
              not over_cap, str(over_cap))
        # 耗时不随闲置数增长的结构性佐证：300 闲置时单条均值仍在绝对
        # 上界内，且与 0 闲置同量级（< 8 倍基线，宽松阈值防沙箱抖动）。
        base_ms = per_msg_readings[0][1]
        top_ms = per_msg_readings[-1][1]
        check("300 闲置时单条耗时与无闲置同量级（< 8x 基线且 < 20ms）",
              top_ms < max(base_ms * 8, 1.0) and top_ms < 20.0,
              f"base={base_ms:.2f}ms top={top_ms:.2f}ms")

        # ---------------- 准备场景数据 ----------------
        W1, W2 = 160, 60
        store.register_entry(conn, "e1", "v1", W1)
        store.register_entry(conn, "e2", "v1", W2)
        for i in range(W1):
            biz = "cross-1" if i == 40 else f"hist-{i}"
            store.ingest(conn, "e1", msg(biz, "kafka-a"), W1)
        for i in range(24):
            store.ingest(conn, "e2", msg(f"e2hist-{i}", "kafka-a"), W2)
        check(f"e1 预置 {W1} 条窗口历史（含 cross-1 特殊消息）",
              store.window_size(conn, "e1") == W1,
              str(store.window_size(conn, "e1")))

        batch_file = work / "batches.json"
        batch_file.write_text(json.dumps([["e1"], ["e2"]]), encoding="utf-8")

        # ---------------- 进程：发布器 + 两个入口 ----------------
        publisher = Proc("publisher",
                         [PYTHON, "-u", "-m", "dedup.publisher",
                          "--db", str(db)], work)
        procs["e1"] = start_entry(work, db, "e1", ports["e1"], W1,
                                  chunk=8, delay=0.08)
        procs["e2"] = start_entry(work, db, "e2", ports["e2"], W2)
        for eid, port in ports.items():
            ok = wait_for(f"{eid} 健康检查",
                          lambda p=port: http_health(p).get(
                              "effective_version") == "v1")
            check(f"入口 {eid} 启动并按 v1 生效", ok)

        # ---------------- B. 按批准备 + 准备中重启 ----------------
        section("B. 批次开始后建索引：准备中 kill 入口并重启续跑")
        rc, out = cli(db, "create-plan", "--rule", "v2",
                      "--batches", str(batch_file))
        check("创建两批计划 [[e1],[e2]] 目标 v2", rc == 0, out)
        plan_id = co.active_plan(conn)["plan_id"]

        # 轮询 e1 的按批准备游标，抓住“推进到中途、未完成”的时刻
        trace_before: list[int] = []
        checkpoint_seq = None
        prep_msg_sent = False
        poll_end = time.time() + 15
        while time.time() < poll_end:
            row = prep_row(conn, plan_id, "e1")
            if row is not None:
                last_seq, done, _bi = row
                trace_before.append(last_seq)
                if last_seq > 0 and not prep_msg_sent:
                    # 准备期间接纳一条新消息：它必须同时拿到当前生效 v1 与
                    # 正在准备的 v2 键（由接入侧三版本集合保证）。
                    r = http_post(ports["e1"], msg("prep-1", "kafka-a"))
                    prep_msg_sent = (r.get("accepted") is True
                                      and r.get("version") == "v1")
                    info(f"准备期接入 prep-1 -> {r}")
                if last_seq >= 24 and not done:
                    checkpoint_seq = last_seq
                    break
            time.sleep(0.01)
        check("观察到 e1 批次准备游标在中途推进（>=24 且未完成）",
              checkpoint_seq is not None, f"trace={trace_before[-8:]}")
        check("准备期消息按当前生效版本 v1 接纳", prep_msg_sent)

        # 批次门控：e2 属于第二批，e1 未完成前不得出现 e2 的准备游标/键
        e2_prep = conn.execute(
            "SELECT COUNT(*) FROM index_prep WHERE plan_id=? AND entry_id='e2'",
            (plan_id,)).fetchone()[0]
        e2_v2_keys = conn.execute(
            "SELECT COUNT(*) FROM msg_keys WHERE entry_id='e2' AND version='v2'"
        ).fetchone()[0]
        check("第二批 e2 在第一批准备期间不建索引（无游标、无 v2 键）",
              e2_prep == 0 and e2_v2_keys == 0,
              f"prep_rows={e2_prep} v2_keys={e2_v2_keys}")

        # 准备中重启 e1：SIGTERM 后确认进程退出、游标已持久化在断点
        procs["e1"].stop()
        check("e1 准备中进程被停止", not procs["e1"].alive())
        persisted = prep_row(conn, plan_id, "e1")
        check("重启前游标已持久化且停在中途（done=0, 0<last_seq<160）",
              persisted is not None and persisted[1] == 0
              and 0 < persisted[0] < W1,
              str(persisted))
        persisted_seq = persisted[0] if persisted else 0
        info(f"kill 时持久化断点 last_seq={persisted_seq}")

        # 重启 e1（同库、同 ID、同端口、同分块参数），轮询续跑轨迹
        procs["e1"] = start_entry(work, db, "e1", ports["e1"], W1,
                                  chunk=8, delay=0.08,
                                  name="entry-e1-restart")
        resume_trace: list[int] = []
        done_ok = False
        resume_end = time.time() + 25
        while time.time() < resume_end:
            row = prep_row(conn, plan_id, "e1")
            if row is not None:
                ls, done, _bi = row
                resume_trace.append(ls)
                if done:
                    done_ok = True
                    break
            time.sleep(0.02)
        check("重启后从断点继续并完成 e1 的 v2 索引准备", done_ok,
              f"trace_tail={resume_trace[-6:]}")
        check("续跑游标未回退/清零，且越过 kill 断点继续推进",
              bool(resume_trace)
              and all(v >= persisted_seq for v in resume_trace)
              and max(resume_trace) > persisted_seq,
              f"checkpoint={persisted_seq} trace={resume_trace[:4]}..{resume_trace[-4:]}")
        ok = wait_for("e1 重启后实际生效 v2",
                      lambda: effective(conn, "e1") == "v2", timeout=15)
        check("重启续跑完成后 e1 实际切换到 v2", ok,
              f"effective={effective(conn, 'e1')}")
        h = wait_for("e1 重启后 HTTP 就绪",
                      lambda: http_health(ports["e1"]).get(
                          "effective_version") == "v2")
        check("重启后 HTTP /health 报告 v2", h)

        # ---------------- 切换后首条消息：新规则 + 完整窗口 ----------
        section("C. 切换/回退后首条消息按当时规则与完整窗口判重")
        k_v2_cross = make_dedup_key(["source", "biz_id"],
                                    msg("cross-1", "kafka-a"))
        r = http_post(ports["e1"], msg("cross-1", "kafka-a"))
        check("切换后第一条消息：与历史 cross-1 完全同键 -> v2 判重"
              "（证明批次回填覆盖完整窗口）",
              r.get("accepted") is False and r.get("duplicate") is True
              and r.get("version") == "v2", str(r))
        cross_key_exists = conn.execute(
            "SELECT 1 FROM msg_keys WHERE entry_id='e1' AND version='v2'"
            " AND key=? LIMIT 1", (k_v2_cross,)).fetchone()
        check("历史 cross-1 的 v2 键由批次准备构建（非接入时全窗扫描）",
              cross_key_exists is not None, k_v2_cross)

        r = http_post(ports["e1"], msg("prep-1", "kafka-a"))
        check("准备期接纳的 prep-1 在切换后按 v2 仍判重",
              r.get("accepted") is False and r.get("version") == "v2", str(r))

        r = http_post(ports["e1"], msg("cross-1", "kafka-b"))
        check("v2 更窄（source+biz）：同 biz 不同 source 正常接纳",
              r.get("accepted") is True and r.get("version") == "v2", str(r))

        am = conn.execute(
            "SELECT COUNT(DISTINCT seq) FROM accepted_msgs WHERE entry_id='e1'"
        ).fetchone()[0]
        v2_seq = conn.execute(
            "SELECT COUNT(DISTINCT seq) FROM msg_keys"
            " WHERE entry_id='e1' AND version='v2'"
        ).fetchone()[0]
        check("生效时刻 v2 键覆盖窗口内全部消息（distinct seq 相等）",
              am == v2_seq, f"accepted={am} v2_seqs={v2_seq}")

        # 升级期间（e1 已跑 v2，计划仍在推进第二批）接纳的消息
        r = http_post(ports["e1"], msg("up-1", "kafka-x"))
        check("升级期间消息 up-1 按 v2 接纳",
              r.get("accepted") is True and r.get("version") == "v2", str(r))

        ok = wait_for("第二批 e2 完成、计划 DONE",
                      lambda: plan_state(conn) == co.DONE
                      and effective(conn, "e2") == "v2", timeout=25)
        check("第二批按顺序启动并完成，计划 DONE，e2 生效 v2", ok,
              f"state={plan_state(conn)} e2={effective(conn, 'e2')}")
        e2_prep_row = prep_row(conn, plan_id, "e2")
        check("e2 的批次准备游标完成",
              e2_prep_row is not None and e2_prep_row[1] == 1,
              str(e2_prep_row))
        order = conn.execute(
            "SELECT (SELECT created_at FROM index_prep WHERE plan_id=?"
            " AND entry_id='e1') <"
            " (SELECT created_at FROM index_prep WHERE plan_id=?"
            " AND entry_id='e2')",
            (plan_id, plan_id)).fetchone()[0]
        check("准备建索引顺序与批次顺序一致（e1 游标早于 e2）", bool(order))

        # DONE 后、回退前接纳的消息：走 DONE 计划的回退基准补键路径
        r = http_post(ports["e1"], msg("done-1", "kafka-y"))
        check("DONE 后消息 done-1 按 v2 接纳",
              r.get("accepted") is True and r.get("version") == "v2", str(r))

        k_v1_up = make_dedup_key(["biz_id"], msg("up-1", "kafka-x"))
        k_v1_done = make_dedup_key(["biz_id"], msg("done-1", "kafka-y"))
        up_base = conn.execute(
            "SELECT 1 FROM msg_keys WHERE entry_id='e1' AND version='v1'"
            " AND key=? LIMIT 1", (k_v1_up,)).fetchone()
        done_base = conn.execute(
            "SELECT 1 FROM msg_keys WHERE entry_id='e1' AND version='v1'"
            " AND key=? LIMIT 1", (k_v1_done,)).fetchone()
        check("升级期消息已为回退基准 v1 留键", up_base is not None, k_v1_up)
        check("DONE 后消息已为回退基准 v1 留键",
              done_base is not None, k_v1_done)

        # ---------------- 回退 ----------------
        section("D. 回退到发布前规则 v1：首条消息完整窗口判重")
        rc, out = cli(db, "rollback")
        check("受理回退 CLI 成功", rc == 0, out)
        ok = wait_for(
            "回退完成且 e1/e2 恢复发布前 v1",
            lambda: plan_state(conn) == co.ROLLED_BACK
            and effective(conn, "e1") == "v1"
            and effective(conn, "e2") == "v1", timeout=25)
        check("计划 ROLLED_BACK，e1/e2 均恢复该入口发布前规则 v1", ok,
              f"state={plan_state(conn)} e1={effective(conn, 'e1')}"
              f" e2={effective(conn, 'e2')}")

        # 回退后第一条 ingest 就是这条跨来源重试：
        # up-1 是升级期在 v2(source+biz) 下接纳的（source=kafka-x），
        # 回退到 v1(biz_id) 后，不同 source 的同 biz 必须判重。
        r = http_post(ports["e1"], msg("up-1", "kafka-z"))
        check("回退后首条消息：升级期消息按发布前 v1(biz_id) 判重"
              "（跨 source 仍命中）",
              r.get("accepted") is False and r.get("duplicate") is True
              and r.get("version") == "v1", str(r))
        r = http_post(ports["e1"], msg("done-1", "kafka-q"))
        check("DONE 后接纳的消息回退后仍参与 v1 判重",
              r.get("accepted") is False and r.get("version") == "v1", str(r))
        r = http_post(ports["e1"], msg("prep-1", "kafka-any"))
        check("准备期接纳的消息回退后仍参与 v1 判重",
              r.get("accepted") is False and r.get("version") == "v1", str(r))
        r = http_post(ports["e1"], msg("cross-1", "kafka-postrb"))
        check("回退后历史窗口消息按 v1 完整判重（cross-1 命中预置历史）",
              r.get("accepted") is False and r.get("version") == "v1", str(r))
        r = http_post(ports["e1"], msg("after-rb-new", "kafka-a"))
        check("回退后全新 biz 正常接纳并返回 v1（未过度判重）",
              r.get("accepted") is True and r.get("version") == "v1", str(r))

        am = conn.execute(
            "SELECT COUNT(DISTINCT seq) FROM accepted_msgs WHERE entry_id='e1'"
        ).fetchone()[0]
        v1_seq = conn.execute(
            "SELECT COUNT(DISTINCT seq) FROM msg_keys"
            " WHERE entry_id='e1' AND version='v1'"
        ).fetchone()[0]
        check("回退生效时 v1 键覆盖窗口内全部消息（distinct seq 相等）",
              am == v1_seq, f"accepted={am} v1_seqs={v1_seq}")

        # ---------------- 收尾结构断言与可读性汇总 ----------------
        section("E. 索引路径与汇总")
        check("判重点查仍走覆盖索引（EXPLAIN 无全表 SCAN）",
              store.explain_uses_index(conn))
        cap2 = conn.execute(
            "SELECT entry_id, seq, COUNT(DISTINCT version) c"
            " FROM msg_keys GROUP BY entry_id, seq HAVING c > 3 LIMIT 5"
        ).fetchall()
        check("全库每条消息版本键数始终 <= 3（含真实发布链路）",
              not cap2, str(cap2))
        idle_rows = conn.execute(
            "SELECT COUNT(*) FROM msg_keys WHERE version LIKE 'idle-%'"
        ).fetchone()[0]
        check("全库无闲置版本键残留", idle_rows == 0, f"rows={idle_rows}")

        n_rules = conn.execute("SELECT COUNT(*) FROM rules").fetchone()[0]
        n_keys = conn.execute("SELECT COUNT(*) FROM msg_keys").fetchone()[0]
        n_prep = conn.execute(
            "SELECT COUNT(*) FROM index_prep WHERE done=1").fetchone()[0]
        info(f"规则版本 {n_rules} 个（其中闲置 300）；msg_keys 行 {n_keys}；"
             f"已完成批次准备游标 {n_prep} 条")
        info("入口实际版本: " + ", ".join(
            f"{r[0]}={r[1]}" for r in conn.execute(
                "SELECT entry_id, effective_version FROM entries"
                " ORDER BY entry_id").fetchall()))
        rc, out = cli(db, "status")
        check("CLI status 可读且包含 plan/effective_version/prep",
              rc == 0 and "effective_version" in out and '"plan"' in out
              and '"prep"' in out, out[:200])
        # 打印一段精简 status 供人工阅读
        try:
            status = json.loads(out)
            for e in status.get("plan", {}).get("entries", []):
                p = e.get("prep") or {}
                info(f"status {e['entry_id']}: plan={e['state']} "
                     f"actual={e.get('actual_version')} "
                     f"prep_done={p.get('done')} last_seq={p.get('last_seq')}")
        except Exception:
            pass

        total = elapsed()
        check(f"整条验证命令在 80 秒内完成（实际 {total:.1f}s）",
              total < 80.0, f"{total:.1f}s")

    finally:
        for p in procs.values():
            p.stop()
        try:
            publisher.stop()
        except Exception:
            pass
        conn.close()

    failed = [n for n, ok, _ in results if not ok]
    print("\n" + "=" * 64, flush=True)
    print(f"批准备验证：共 {len(results)} 项检查，通过 "
          f"{len(results) - len(failed)} 项，失败 {len(failed)} 项，"
          f"耗时 {elapsed():.1f}s", flush=True)
    if failed:
        print("失败项:", flush=True)
        for n, _ok, detail in results:
            if not _ok:
                print(f"  - {n} {detail}", flush=True)
        print(f"\n现场目录（含日志与 {db}）: {work}", flush=True)
        for name in ("entry-e1.log", "entry-e1-restart.log", "publisher.log"):
            lp = work / "logs" / name
            if lp.exists():
                print(f"\n--- {name} 末尾 ---\n{lp.read_text(errors='replace')[-800:]}",
                      flush=True)
        return 1
    print("全部验证通过 ✅  （闲置版本不放大单条工作量 / 准备中重启续跑 / "
          "回退首条完整窗口判重）", flush=True)
    print(f"现场目录: {work}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
