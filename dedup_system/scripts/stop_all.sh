#!/usr/bin/env bash
# 停止 start_all.sh 拉起的全部进程（发布器 + 入口）。
# 用法: scripts/stop_all.sh [数据库目录]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORK="${1:-$ROOT/runtime}"

shopt -s nullglob
for pidfile in "$WORK"/pids/*.pid; do
  pid="$(cat "$pidfile")"
  name="$(basename "$pidfile" .pid)"
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" && echo "停止 $name (pid $pid)"
  fi
  rm -f "$pidfile"
done
