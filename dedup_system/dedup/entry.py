"""消息入口进程：HTTP 接入 + 任务执行循环，可独立启停/重启。

- 接入：POST /ingest，判重逻辑全在 store.ingest（索引点查，不扫窗口）；
- 任务：后台线程按 entry_tasks 台账执行，切换前先分块回填目标规则历史键；
- 围栏：任务编号是全局单调操作序，入口只应用编号大于 applied_task_id 的
  任务，迟到的旧任务标记 STALE，永不覆盖后续操作已生效的版本；
- 状态：全部在共享 SQLite，进程重启后从台账断点续跑。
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
        self.backfill_chunk = backfill_chunk
        # 测试/演练用：每个回填分块后的额外延迟，默认 0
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

    def _next_task(self, conn: sqlite3.Connection) -> dict[str, Any] | None:
        """本入口最早的 PENDING 任务（按编号即操作序）。"""
        row = conn.execute(
            "SELECT task_id, plan_id, kind, want_version FROM entry_tasks"
            " WHERE entry_id=? AND status=? ORDER BY task_id LIMIT 1",
            (self.entry_id, co.TASK_PENDING),
        ).fetchone()
        if row is None:
            return None
        return {"task_id": row[0], "plan_id": row[1], "kind": row[2],
                "want_version": row[3]}

    def _apply_task(self, conn: sqlite3.Connection,
                    task: dict[str, Any]) -> None:
        """原子地应用一个任务：编号围栏保证旧任务不能覆盖新版本。"""
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT applied_task_id FROM entries WHERE entry_id=?",
                (self.entry_id,),
            ).fetchone()
            applied = row[0] if row else 0
            if task["task_id"] <= applied:
                # 迟到的旧任务：后续操作已生效，本任务永不落地
                conn.execute(
                    "UPDATE entry_tasks SET status=? WHERE task_id=?",
                    (co.TASK_STALE, task["task_id"]),
                )
            else:
                # 切换前必须完成目标规则的历史键回填（分块，见 _loop）
                if task["kind"] == co.SWITCH and not store.backfill_ready(
                    conn, self.entry_id, task["want_version"]
                ):
                    conn.execute("ROLLBACK")
                    return
                conn.execute(
                    "UPDATE entries SET effective_version=?, applied_task_id=?"
                    " WHERE entry_id=?",
                    (task["want_version"], task["task_id"], self.entry_id),
                )
                conn.execute(
                    "UPDATE entry_tasks SET status=? WHERE task_id=?",
                    (co.TASK_DONE, task["task_id"]),
                )
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise

    def _loop(self) -> None:
        """按任务台账执行本入口的切换/恢复任务，重启后自动续跑。

        准备切换期间入口始终按当前实际生效规则接入，本循环不做任何
        全窗口扫描（回填每次只取一个分块）。任务严格按编号应用，
        编号围栏确保迟到的旧任务不能覆盖后续操作的生效版本。
        """
        conn = self._conn()
        while not self._stop.is_set():
            try:
                task = self._next_task(conn)
                if task is not None:
                    # 1) 切换任务先分块回填目标规则的历史判重键
                    if task["kind"] == co.SWITCH:
                        finished, _ = store.backfill_once(
                            conn, self.entry_id, task["want_version"],
                            self.backfill_chunk)
                        if self.backfill_delay:
                            if self._stop.wait(self.backfill_delay):
                                break
                        if finished:
                            self._apply_task(conn, task)
                    else:
                        # 2) 恢复任务直接按编号围栏应用
                        self._apply_task(conn, task)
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
