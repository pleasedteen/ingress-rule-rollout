#!/usr/bin/env bash
# 交付测试命令（本地离线，仅依赖 Python 标准库）：
#   1) e2e_test.py       跨批发布、暂停时回退、故障恢复（67 项断言）
#   2) accounting_test.py 按计划编号的分阶段记账核对（预期 vs 实际，62 项断言）
# 要求 80 秒内完成；任一失败整体退出码 1。
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

echo "########## 套件 1/2：发布/回退/故障恢复 ##########"
python3 tests/e2e_test.py
echo
echo "########## 套件 2/2：分阶段记账（按计划编号查旧账） ##########"
python3 tests/accounting_test.py
