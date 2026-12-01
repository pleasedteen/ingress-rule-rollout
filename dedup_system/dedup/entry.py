"""消息入口进程：HTTP 接入 + 任务执行循环，可独立启停/重启。

- 接入：POST /ingest，判重逻辑全在 store.ingest（索引点查，不扫窗口）；
- 任务：后台线程持续为目标规则回填历史键，并把 SWITCHING 任务实际落地；
- 状态：全部在共享 SQLite，进程重启后注册时沿用库中生效版本，自动续跑。
"""
from __future__ import annotations

import json
import os
import signal
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from . import coordinator as co
from . import db as dbmod
from . import store


class EntryService:
    def __init__(self, db_path: str, entry_id: str, version: str,
                 window_n: int, backfill_chunk: int = 200):
        self.db_path = db_path
        self.entry_id = entry_id
        self.window_n = window_n
        # 测试/演练用：每个准备分块的条数（可用环境变量覆盖）
        self.backfill_chunk = int(
            os.environ.get("DEDUP_BACKFILL_CHUNK", str(backfill_chunk)))
        # 测试/演练用：每个准备分块后的额外延迟，默认 0
        self.backfill_delay = float(os.environ.get("DEDUP_BACKFILL_DELAY", "0"))
        self._local = threading.local()
        self._stop = threading.Event()
        info = self._conn_run(
            store.register_entry, entry_id, version, window_n
        )
        self.effective_version = info["effective_version"]
        self.window_n = info["window_n"]

    # ------------------------------------------------------------ 连接管理

    def _conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = dbmod.connect(self.db_path)
            self._local.conn = conn
        return conn

    def _conn_run(self, fn, *args):
        return fn(self._conn(), *args)

    # ------------------------------------------------------------ HTTP

    def make_handler(self):
        svc = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):  # 静音默认访问日志
                pass

            def _send(self, code: int, payload: dict[str, Any]):
                body = json.dumps(payload, ensure_ascii=False).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                if self.path in ("/health", "/status"):
                    conn = svc._conn()
                    self._send(200, {
                        "entry_id": svc.entry_id,
                        "effective_version":
                            store.effective_version(conn, svc.entry_id),
                        "window_n": svc.window_n,
                        "stored": store.window_size(conn, svc.entry_id),
                    })
                else:
                    self._send(404, {"error": "not found"})

            def do_POST(self):
                if self.path != "/ingest":
                    self._send(404, {"error": "not found"})
                    return
                try:
                    length = int(self.headers.get("Content-Length", 0))
                    message = json.loads(self.rfile.read(length) or b"{}")
                    if not isinstance(message, dict):
                        raise ValueError("message must be a JSON object")
                    result = store.ingest(svc._conn(), svc.entry_id,
                                          message, svc.window_n)
                    self._send(200, result)
                except (ValueError, json.JSONDecodeError) as exc:
                    self._send(400, {"error": str(exc)})
                except sqlite3.Error as exc:
                    self._send(500, {"error": f"db error: {exc}"})

        return Handler

    # ------------------------------------------------------------ 任务循环

    def _loop(self) -> None:
        """持续执行与本入口相关的任务：按批准备索引 + 实际切换/恢复。

        只有本入口所在批次进入 SWITCHING 后才开始为目标版本分块建键
        （批次开始前不建该索引，严格按批次顺序推进）；准备期间接入始终
        按当前实际生效规则，本循环不做任何全窗口扫描（每次只取一个分块，
        游标持久化，重启从断点续跑）。
        """
        conn = self._conn()
        while not self._stop.is_set():
            try:
                plan = co.active_plan(conn)
                if plan is not None:
                    target = plan["target_rule"]
                    row = conn.execute(
                        "SELECT state, base_version, batch_idx"
                        " FROM plan_entries"
                        " WHERE plan_id=? AND entry_id=?",
                        (plan["plan_id"], self.entry_id),
                    ).fetchone()
                    if row is not None:
                        pstate, base_version, batch_idx = row
                        # 1) 批次已开始：为目标规则历史消息分块准备判重索引。
                        #    游标按 (计划,入口,版本) 持久化，重启后续做。
                        if pstate == co.SWITCHING:
                            store.prepare_chunk(
                                conn, plan["plan_id"], self.entry_id, target,
                                self.backfill_chunk, batch_idx or 0)
                            if self.backfill_delay:
                                if self._stop.wait(self.backfill_delay):
                                    break
                            # 2) 准备就绪后实际生效新规则（单行更新，不扫窗）
                            if store.prepare_ready(
                                conn, plan["plan_id"], self.entry_id, target
                            ):
                                conn.execute(
                                    "UPDATE entries SET effective_version=?"
                                    " WHERE entry_id=?",
                                    (target, self.entry_id),
                                )
                        # 3) 回退任务：实际回到该入口发布前快照的规则（单行更新）
                        elif pstate == co.RESTORING:
                            conn.execute(
                                "UPDATE entries SET effective_version=?"
                                " WHERE entry_id=?",
                                (base_version, self.entry_id),
                            )
                        # PENDING / SWITCHED / RESTORED：不主动建索引
                store.heartbeat(conn, self.entry_id)
            except sqlite3.Error:
                pass  # 锁竞争等下一轮重试
            self._stop.wait(0.1)

    def serve(self, host: str, port: int) -> None:
        worker = threading.Thread(target=self._loop, daemon=True)
        worker.start()
        httpd = ThreadingHTTPServer((host, port), self.make_handler())
        httpd.daemon_threads = True

        def _shutdown(signum, frame):
            self._stop.set()
            threading.Thread(target=httpd.shutdown, daemon=True).start()

        signal.signal(signal.SIGTERM, _shutdown)
        signal.signal(signal.SIGINT, _shutdown)
        try:
            httpd.serve_forever()
        finally:
            httpd.server_close()


def main(argv: list[str] | None = None) -> int:
    import argparse
    import sys

    parser = argparse.ArgumentParser(description="本地消息判重入口")
    parser.add_argument("--db", required=True, help="SQLite 数据库路径")
    parser.add_argument("--id", dest="entry_id", required=True,
                        help="入口 ID（重启时必须一致）")
    parser.add_argument("--rule", required=True,
                        help="首次注册时的规则版本；重启后以库中版本为准")
    parser.add_argument("--window", type=int, default=100,
                        help="最近 N 条已接纳消息的窗口大小")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args(argv)

    conn = dbmod.connect(args.db)
    dbmod.init_db(conn)
    conn.close()

    service = EntryService(args.db, args.entry_id, args.rule, args.window)
    print(f"[entry {args.entry_id}] listening on {args.host}:{args.port}"
          f" effective={service.effective_version} window={service.window_n}",
          flush=True)
    service.serve(args.host, args.port)
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main())
