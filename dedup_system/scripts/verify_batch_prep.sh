#!/usr/bin/env bash
# 一条本地命令验证“按批准备判重索引”改造：
#   A. 闲置规则版本积累不放大单条消息的版本键工作量（上限 3 版本）；
#   B. 批次开始后才建所需新索引，准备中 kill 入口、重启后从断点续做；
#   C. 切换/回退后第一条消息按当时规则与完整窗口判重，回退用入口发布前
#      规则，准备/升级期间接纳且仍在窗内的消息继续参与判重。
# 要求 80 秒内输出可读结果；全部通过退出码 0，任一失败退出码 1。
#
# 用法: scripts/verify_batch_prep.sh
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
exec python3 -u tests/verify_batch_prep.py "$@"
