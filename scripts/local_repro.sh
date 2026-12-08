#!/usr/bin/env bash
# 一键本地复现：
#   1) 全部单元测试（WAL 恢复 / 存储 / FD 池 / 合成暂停门）
#   2) WAL 句柄上限=2、三场次并发 + /proc 核对、等待/503/重试、暂停隔离
#   3) 半写尾退出 → 重启后同时点播+补传 → 再重启可读 → 重送/冲突规则
#
# 只用仓库自带样音与 Python 标准库复现脚本；服务依赖 fastapi/uvicorn。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"
mkdir -p .repro

# 选择一个能 import fastapi/uvicorn 的 Python：优先仓库 .venv，其次系统 python3
PY=""
for cand in "$ROOT/.venv/bin/python" python3; do
  if "$cand" -c "import fastapi, uvicorn" >/dev/null 2>&1; then
    PY="$cand"
    break
  fi
done
if [ -z "$PY" ]; then
  echo "[setup] 未找到带 fastapi/uvicorn 的 Python，尝试安装 app/requirements.txt ..."
  if python3 -m pip install --user --break-system-packages -r "$ROOT/app/requirements.txt" >/dev/null 2>&1; then
    PY=python3
  else
    echo "[setup] 自动安装失败。请手动执行："
    echo "        python3 -m pip install --user -r app/requirements.txt"
    echo "     或  python3 -m venv .venv && .venv/bin/pip install -r app/requirements.txt"
    exit 2
  fi
fi
echo "[setup] 使用解释器: $PY ($("$PY" -c 'import sys; print(sys.executable)'))"

echo
echo "=================================================================="
echo "[1/3] 单元测试"
echo "=================================================================="
"$PY" -m unittest discover -s tests -v 2>&1 | tee .repro/unit-tests.log

echo
echo "=================================================================="
echo "[2/3] WAL FD 上限复现（cap=2 + /proc 三场次并发；cap=3 暂停隔离）"
echo "=================================================================="
"$PY" scripts/repro_fd_cap.py auto 2>&1 | tee .repro/fd-cap-report.log

echo
echo "=================================================================="
echo "[3/3] 半写退出 → 并发点播/补传 → 重启可读 → 重送/冲突"
echo "=================================================================="
"$PY" scripts/repro_recovery.py 2>&1 | tee .repro/recovery-report.log

echo
echo "=================================================================="
echo "全部复现步骤完成。日志与报告："
echo "  .repro/unit-tests.log"
echo "  .repro/fd-cap-report.log   (机器可读: .repro/fd-cap-report.json)"
echo "  .repro/recovery-report.log"
echo "  .repro/logs/uvicorn-*.log (各次服务日志)"
echo "=================================================================="
