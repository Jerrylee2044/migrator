@echo off
chcp 65001 >nul
set PYTHONUTF8=1
set PYTHONIOENCODING=utf-8
cd /d "%~dp0"

set "PY="
python -c "import sys" >nul 2>nul && set "PY=python"
if not defined PY (
  py -3 -c "import sys" >nul 2>nul && set "PY=py -3"
)
if not defined PY (
  echo 未找到 Python 3，请安装后勾选 Add Python to PATH
  pause
  exit /b 1
)

%PY% -c "import fastapi, paramiko, uvicorn" >nul 2>nul
if errorlevel 1 (
  echo 安装依赖...
  %PY% -m pip install -r requirements.txt
  if errorlevel 1 (
    echo 依赖安装失败，请手动执行：%PY% -m pip install -r requirements.txt
    pause
    exit /b 1
  )
)
%PY% run.py
pause
