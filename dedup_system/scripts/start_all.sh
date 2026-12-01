#!/usr/bin/env bash
# 一键本地拉起：1 个发布器 + 4 个消息入口（各自独立进程，可单独 kill/重启）。
# 用法: scripts/start_all.sh [数据库目录]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORK="${1:-$ROOT/runtime}"
mkdir -p "$WORK/logs" "$WORK/pids"
DB="$WORK/state.db"

# 规则与初始入口（窗口 N=5）。规则也可后续用 CLI 增补。
python3 -m dedup.cli --db "$DB" init
python3 -m dedup.cli --db "$DB" add-rule --version v1 --attrs source,biz_id
python3 -m dedup.cli --db "$DB" add-rule --version v2 --attrs biz_id

BASE_PORT="${BASE_PORT:-18080}"
ENTRIES=(e1 e2 e3 e4)

start_proc() {
  local name="$1"; shift
  local pidfile="$WORK/pids/$name.pid"
  if [[ -f "$pidfile" ]] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
    echo "$name 已在运行 (pid $(cat "$pidfile"))，跳过"
    return
  fi
  ( "$@" >"$WORK/logs/$name.log" 2>&1 & echo $! >"$pidfile" )
  echo "启动 $name (pid $(cat "$pidfile"))"
}

start_proc publisher python3 -m dedup.publisher --db "$DB"
for i in "${!ENTRIES[@]}"; do
  eid="${ENTRIES[$i]}"
  port=$((BASE_PORT + i))
  start_proc "entry-$eid" python3 -m dedup.entry \
    --db "$DB" --id "$eid" --rule v1 --window 5 --port "$port"
done

sleep 1
echo
echo "数据库:     $DB"
echo "入口端口:   ${ENTRIES[*]} -> $BASE_PORT..$((BASE_PORT + ${#ENTRIES[@]} - 1))"
echo "停止:       scripts/stop_all.sh $WORK"
echo "接入示例:   curl -s -X POST http://127.0.0.1:$BASE_PORT/ingest \\"
echo "              -H 'Content-Type: application/json' \\"
echo "              -d '{\"id\":\"m1\",\"attrs\":{\"source\":\"kafka-a\",\"biz_id\":\"o-1\"}}'"
echo "查看进度:   python3 -m dedup.cli --db $DB status"
