#!/usr/bin/env bash
# 灰度门槛离线验证命令：
#   在 80 秒内本地拉起发布器 + 消息入口（纯标准库、无外部依赖），
#   分别验证“干净流量全批采满 -> 逐批放行完成”和
#   “出现新拦旧纳触线 -> 停止放行 -> 当前批启用后自动回退”，
#   并覆盖发布器/入口重启后的样本与回退决定持久性，输出可读结果。
# 用法: scripts/gray_check.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

echo "############################################################"
echo "# 灰度门槛（可选 canary）离线验证  预算上限 80 秒"
echo "# 项目目录: $ROOT"
echo "############################################################"

# timeout 兜底：任何意外挂起都会在 80s 被终止并返回非零。
exec timeout --signal=TERM --kill-after=5s 80s \
  python3 tests/gray_verify.py "$@"
