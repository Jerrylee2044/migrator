#!/usr/bin/env python3
"""跨平台自检：不连接任何远端主机，验证依赖、静态页、HTTP、日志轮转与卡死终止。

用法：python selftest.py
全部通过时退出码为 0，任一失败为 1，依赖缺失为 2。
"""
import os
import json
import platform
import shutil
import socket
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
RESULTS = []


def check(name, fn):
    try:
        detail = fn() or ""
        RESULTS.append((True, name))
        print(f"[PASS] {name}" + (f"  {detail}" if detail else ""))
    except Exception as e:
        RESULTS.append((False, name))
        print(f"[FAIL] {name}  {type(e).__name__}: {e}")


def need(cond, msg):
    if not cond:
        raise AssertionError(msg)


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def http_get(url, token=None, timeout=8):
    req = urllib.request.Request(url)
    if token:
        req.add_header("X-Token", token)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, r.read()


def main():
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass

    print("=" * 62)
    print("迁移控制台自检")
    print(f"系统   : {platform.platform()}")
    print(f"Python : {sys.version.split()[0]}  ({sys.executable})")
    print(f"目录   : {HERE}")
    print("=" * 62)

    tmp = Path(tempfile.mkdtemp(prefix="migrator-selftest-"))
    os.environ["HOME"] = str(tmp)
    os.environ["USERPROFILE"] = str(tmp)  # Windows 的 Path.home()
    os.environ["LOG_MAX_BYTES"] = "2000"
    os.environ["STALL_SECONDS"] = "1"
    os.environ["STALL_ACTION"] = "abort"

    check("Python 版本 >= 3.9", lambda: need(sys.version_info >= (3, 9), "版本过低"))
    check("静态首页存在", lambda: need((HERE / "static" / "index.html").is_file(),
                                  "缺少 static/index.html"))
    check("临时目录可写", lambda: (tmp / "w.tmp").write_text("ok", encoding="utf-8"))

    try:
        import app
    except ImportError as e:
        print(f"\n缺少依赖：{e}")
        print("请执行：python -m pip install -r requirements.txt")
        return 2

    port = free_port()
    check("应用可导入", lambda: need(app.TOKEN, "TOKEN 为空"))
    check("日志写入 UTF-8", lambda: _log_roundtrip(app, tmp))

    try:
        import uvicorn
        cfg = uvicorn.Config(app.app, host="127.0.0.1", port=port,
                             log_level="warning", ws="none")
        server = uvicorn.Server(cfg)
        th = threading.Thread(target=server.run, daemon=True)
        th.start()

        def wait_up():
            end = time.time() + 20
            while time.time() < end:
                if getattr(server, "started", False):
                    return
                time.sleep(0.2)
            raise AssertionError("服务 20 秒内未启动")

        check("HTTP 服务启动", wait_up)

        base = f"http://127.0.0.1:{port}"

        def index_ok():
            code, body = http_get(base + "/")
            need(code == 200, f"HTTP {code}")
            need("迁移" in body.decode("utf-8", "replace"), "首页内容异常")

        check("首页 200", index_ok)

        token_box = {}

        def bootstrap():
            code, body = http_get(base + "/api/bootstrap")
            need(code == 200, f"HTTP {code}")
            token_box["t"] = json.loads(body)["token"]

        check("接口 bootstrap", bootstrap)

        def state_ok():
            code, body = http_get(base + "/api/state", token_box["t"])
            need(code == 200, f"HTTP {code}")
            s = json.loads(body)
            for k in ("jobs", "queue", "recovered"):
                need(k in s, f"缺少字段 {k}")

        check("接口 state", state_ok)

        def queue_cancel():
            qid = "selftest1"
            app.QUEUE.append({"id": qid, "job_id": "none", "job_name": "selftest",
                              "action": "incr"})
            r = app.cancel_queue(qid)
            need(r.get("ok") is True, "取消未生效")
            need(all(x.get("id") != qid for x in app.QUEUE), "队列仍存在该项")

        check("队列取消", queue_cancel)

        def stall_abort():
            import threading as _t
            task = {"id": "st", "job": "j", "job_name": "x", "action": "incr",
                    "status": "running", "started_ts": time.time() - 60,
                    "log": str(tmp / "stall.log"), "pct": 0, "bytes": 0,
                    "last_change": time.time() - 60, "cancel": _t.Event(),
                    "log_bytes": 0, "stalled": False}
            app.TASKS["st"] = task
            app.check_stalls()
            need(task["cancel"].is_set(), "未触发终止")
            need(task.get("abort_reason"), "未记录原因")

        check("卡死自动终止", stall_abort)

        def oversized_rotate():
            need((tmp / "rot.log.1").exists(), "未生成 .1")
            need((tmp / "rot.log").read_text(encoding="utf-8").startswith("["),
                 "轮转后的新日志内容异常")

        check("日志轮转", oversized_rotate)

        server.should_exit = True
        th.join(timeout=8)
        check("HTTP 服务停止", lambda: need(not th.is_alive(), "线程未退出"))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    failed = [n for ok, n in RESULTS if not ok]
    print("-" * 62)
    print(f"结果：{len(RESULTS) - len(failed)} 通过 / {len(failed)} 失败")
    for n in failed:
        print(f"  失败项：{n}")
    print("=" * 62)
    return 0 if not failed else 1


def _log_roundtrip(app, tmp):
    task = {"id": "t", "job": "j", "log": str(tmp / "rot.log"), "log_bytes": 0}
    for i in range(100):
        app.log_line(task, f"第 {i} 行 " + "x" * 40)
    need((tmp / "rot.log").exists(), "日志不存在")
    (tmp / "rot.log").read_text(encoding="utf-8")


if __name__ == "__main__":
    sys.exit(main())
