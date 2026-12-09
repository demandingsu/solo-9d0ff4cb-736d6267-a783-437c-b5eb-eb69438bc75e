#!/usr/bin/env bash
# 全量验收：WAL 单元 -> HTTP 功能/并发 -> 200 张资源预算 -> SIGKILL 崩溃恢复
set -euo pipefail

cd "$(dirname "$0")"
PY="${TEST_PYTHON:-$PWD/.venv/bin/python}"
mkdir -p test-runs

echo "== [1/4] WAL 引擎单元测试 =="
"$PY" -I tests/test_storage.py -v

echo "== [2/4] HTTP 功能与并发测试 =="
"$PY" -I tests/test_http.py -v

echo "== [3/4] 200 张连续收图资源预算 =="
"$PY" -I tests/test_stress.py -v

echo "== [4/4] SIGKILL 崩溃恢复 =="
"$PY" -I tests/test_crash.py -v

echo
echo "全部验收通过。"
