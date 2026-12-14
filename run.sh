#!/bin/bash
# 启动迁移控制台（跨平台启动器，自动选端口并打开浏览器）
set -e
cd "$(dirname "$0")"

if ! python3 -c "import fastapi, paramiko, uvicorn" >/dev/null 2>&1; then
  echo "安装依赖…"
  python3 -m pip install --user --break-system-packages -r requirements.txt
fi

exec python3 run.py
