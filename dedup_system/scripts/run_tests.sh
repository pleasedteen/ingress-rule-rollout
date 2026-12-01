#!/usr/bin/env bash
# 交付测试命令：端到端覆盖跨批发布、暂停时回退、故障恢复。
# 要求 80 秒内完成；通过退出码 0。
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
exec python3 tests/e2e_test.py
