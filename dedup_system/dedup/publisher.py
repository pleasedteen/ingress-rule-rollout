"""发布器进程：循环推进发布状态机。无状态，可随时 kill/重启。"""
from __future__ import annotations

import signal
import sqlite3
import sys
import threading
import time

from . import coordinator as co
from . import db as dbmod


class Publisher:
    def __init__(self, db_path: str, interval: float = 0.1):
        self.db_path = db_path
        self.interval = interval
        self._stop = threading.Event()
        self.conn: sqlite3.Connection | None = None

    def stop(self, *_) -> None:
        self._stop.set()

    def run(self) -> None:
        signal.signal(signal.SIGTERM, self.stop)
        signal.signal(signal.SIGINT, self.stop)
        self.conn = dbmod.connect(self.db_path)
        dbmod.init_db(self.conn)
        self.conn.execute(
            "INSERT INTO meta(key, value) VALUES('publisher_pid', ?)"
            " ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (str(__import__("os").getpid()),),
        )
        while not self._stop.is_set():
            try:
                co.tick(self.conn)
            except sqlite3.Error:
                pass  # 锁竞争，下轮重试
            self._stop.wait(self.interval)


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="本地消息判重发布器")
    parser.add_argument("--db", required=True, help="SQLite 数据库路径")
    parser.add_argument("--interval", type=float, default=0.1,
                        help="状态机轮询间隔秒数")
    args = parser.parse_args(argv)
    Publisher(args.db, args.interval).run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
