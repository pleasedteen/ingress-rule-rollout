#!/usr/bin/env bash
# 交付测试命令（单条本地命令，要求 80 秒内跑完）：
#   1) e2e_test.py         跨批发布、暂停/恢复/回退、故障恢复、滑动窗口
#   2) parallel_e2e_test.py 离线并行、按计划管控、重启续跑、回退冲突、编号围栏
# 两个套件各自使用独立临时库与端口，互不影响；全部通过退出码 0。
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

echo "########## 套件 1/2：基础发布/回退/故障恢复 ##########"
python3 tests/e2e_test.py
echo
echo "########## 套件 2/2：离线并行、重启与回退冲突 ##########"
python3 tests/parallel_e2e_test.py

echo
echo "全部端到端套件通过 ✅"
