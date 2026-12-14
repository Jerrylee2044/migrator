#!/usr/bin/env python3
"""跨平台启动器：选择空闲端口、启动服务并打开浏览器。"""
import os
import socket
import sys
import threading
import webbrowser

HOST = "127.0.0.1"


def force_utf8() -> None:
    """Windows 下重定向输出默认用 GBK，这里统一成 UTF-8，避免中文报错。"""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass


def free_port(preferred: int) -> int:
    for port in [preferred] + list(range(preferred + 1, preferred + 30)):
        s = socket.socket()
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind((HOST, port))
            s.close()
            return port
        except OSError:
            s.close()
    raise SystemExit("找不到可用端口，请用 PORT=xxxx 指定")


def main() -> None:
    force_utf8()
    preferred = int(os.environ.get("PORT") or 8766)
    port = preferred if os.environ.get("PORT") else free_port(preferred)
    os.environ["PORT"] = str(port)
    url = f"http://{HOST}:{port}"
    print(f"迁移控制台：{url}")
    if os.environ.get("NO_BROWSER") != "1":
        threading.Timer(1.2, lambda: webbrowser.open(url)).start()
    try:
        import uvicorn
        from app import app  # 导入时启动后台线程（队列/卡死看门狗）
    except ImportError as e:
        print(f"缺少依赖：{e}\n请先执行：python -m pip install -r requirements.txt")
        sys.exit(1)
    uvicorn.run(app, host=HOST, port=port, log_level="info", ws="none")


if __name__ == "__main__":
    main()
