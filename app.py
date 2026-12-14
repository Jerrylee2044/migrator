#!/usr/bin/env python3
"""迁移控制台 —— 本地 Web 版 rsync 目录迁移工具。

绑定 127.0.0.1，通过 SSH 在目标主机上执行检查/同步/校验/切换。
"""
import asyncio
import base64
import hashlib
import sys
import json
import os
import posixpath
import queue
import re
import secrets
import shlex
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

import paramiko
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

if getattr(sys, "frozen", False):
    APP_DIR = Path(getattr(sys, "_MEIPASS", Path(sys.executable).parent))
else:
    APP_DIR = Path(__file__).resolve().parent
HOME = Path.home() / ".migrator"
LOGS = HOME / "logs"
HOME.mkdir(parents=True, exist_ok=True)
LOGS.mkdir(parents=True, exist_ok=True)
PROFILES = HOME / "profiles.json"
HISTORY = HOME / "history.json"
KNOWN_HOSTS = HOME / "known_hosts"
TASKS_JSON = HOME / "tasks.json"
RECOVERED: List[Dict[str, Any]] = []
QUEUE: List[Dict[str, Any]] = []
QUEUE_LOCK = threading.Lock()
_LAST_JOURNAL = 0.0
STALL_SECONDS = int(os.environ.get("STALL_SECONDS", "1800"))
STALL_ACTION = os.environ.get("STALL_ACTION", "warn")      # warn | abort
STALL_RETRY = os.environ.get("STALL_RETRY", "0") == "1"
LOG_MAX_BYTES = int(os.environ.get("LOG_MAX_BYTES", str(200 * 1024 * 1024)))

TOKEN = secrets.token_urlsafe(16)
app = FastAPI(title="迁移控制台")

STATE_LOCK = threading.RLock()
SSH: Optional["Session"] = None
SSH_DETAIL: Dict[str, Any] = {}
CUTOVER_CACHE: Dict[str, tuple] = {}
JOBS: List[Dict[str, Any]] = []
TASKS: Dict[str, Dict[str, Any]] = {}
HIST: List[Dict[str, Any]] = []

RSYNC_BASE = [
    "rsync", "-aHAX", "--numeric-ids", "--whole-file", "--no-compress",
    "--partial-dir=.rsync-partial", "--exclude=.rsync-partial/",
]

PROGRESS_RE = re.compile(r"^\s*([\d,]+)\s+(\d+)%\s+([\d.]+\w?B/s)")
ITEM_RE = re.compile(r"^[>ch][fdL]")
SYSTEM_MOUNTS = {"/", "/boot", "/boot/efi", "/home"}


# ------------------------------------------------------------------ 工具函数
def now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def q(s: str) -> str:
    return shlex.quote(s)


def norm_dir(p: str) -> str:
    p = p.strip()
    if not p.startswith("/"):
        raise ValueError("必须是绝对路径")
    return p if p.endswith("/") else p + "/"


def validate_pair(src: str, dst: str) -> None:
    a = posixpath.normpath(src).rstrip("/")
    b = posixpath.normpath(dst).rstrip("/")
    if a == b:
        raise ValueError("源目录与目标目录不能相同")
    if b == a or b.startswith(a + "/"):
        raise ValueError("目标目录不能位于源目录之内")
    if a == b or a.startswith(b + "/"):
        raise ValueError("源目录不能位于目标目录之内")


def load_profiles() -> None:
    global JOBS
    if PROFILES.exists():
        try:
            data = json.loads(PROFILES.read_text(encoding="utf-8"))
            JOBS = data.get("jobs", [])
        except Exception:
            JOBS = []


def save_profiles() -> None:
    PROFILES.write_text(json.dumps({"jobs": JOBS}, ensure_ascii=False, indent=2), encoding="utf-8")
    os.chmod(PROFILES, 0o600)


def load_history() -> None:
    global HIST
    if HISTORY.exists():
        try:
            HIST = json.loads(HISTORY.read_text(encoding="utf-8"))[-500:]
        except Exception:
            HIST = []


def job_history(job: Dict[str, Any], limit: int = 20) -> List[Dict[str, Any]]:
    items = [x for x in HIST
             if x.get("job_id") == job["id"]
             or (not x.get("job_id") and x.get("job") == job["name"])]
    return items[-limit:]


def append_history(item: Dict[str, Any]) -> None:
    HIST.append(item)
    if len(HIST) > 500:
        HIST[:] = HIST[-500:]
    try:
        HISTORY.write_text(json.dumps(HIST, ensure_ascii=False, indent=2), encoding="utf-8")
        os.chmod(HISTORY, 0o600)
    except Exception:
        pass


load_profiles()
load_history()


def load_journal() -> None:
    if not TASKS_JSON.exists():
        return
    try:
        data = json.loads(TASKS_JSON.read_text(encoding="utf-8"))
    except Exception:
        data = []
    for t in data:
        if t.get("status") == "running":
            RECOVERED.append({
                "id": t.get("id"), "job": t.get("job"), "job_name": t.get("job_name"),
                "action": t.get("action"), "log": t.get("log"),
                "started": t.get("started"), "pidfile": t.get("pidfile", ""),
                "status": "interrupted", "monitoring": False,
                "elapsed": max(0, int(time.time() - t.get("started_ts", time.time()))),
            })
            append_history({"time": t.get("started"), "job": t.get("job_name"),
                            "job_id": t.get("job"),
                            "action": t.get("action"), "status": "interrupted",
                            "elapsed": 0, "message": "应用重启，任务中断，检查远端进程"})
    try:
        TASKS_JSON.unlink()
    except Exception:
        pass


def save_journal(force: bool = False) -> None:
    global _LAST_JOURNAL
    t = time.time()
    if not force and t - _LAST_JOURNAL < 20:
        return
    _LAST_JOURNAL = t
    try:
        with STATE_LOCK:
            data = [{k: v for k, v in x.items() if k != "cancel"}
                    for x in TASKS.values() if x.get("status") == "running"]
        TASKS_JSON.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
        os.chmod(TASKS_JSON, 0o600)
    except Exception:
        pass


def check_stalls() -> None:
    now_ts = time.time()
    for t in list(TASKS.values()):
        if t.get("status") != "running":
            continue
        last = t.get("last_change") or t.get("started_ts", now_ts)
        idle = int(now_ts - last)
        if idle >= STALL_SECONDS:
            if not t.get("stalled"):
                t["stalled"] = True
                t["last_stall_warn"] = now_ts
                log_line(t, f"[{now()}] [WARN] 已 {(idle + 59) // 60} 分钟没有进度，请检查源/目标存储是否卡住")
                BUS.publish({"type": "stalled", "task": t["id"], "job": t["job"],
                             "seconds": idle})
                if STALL_ACTION == "abort":
                    t["abort_reason"] = f"卡死：{(idle + 59) // 60} 分钟没有进度，已自动终止"
                    log_line(t, f"[{now()}] [ERROR] {t['abort_reason']}")
                    t["cancel"].set()
            elif now_ts - t.get("last_stall_warn", 0) >= 600:
                t["last_stall_warn"] = now_ts
                log_line(t, f"[{now()}] [WARN] 仍然没有进度（已 {(idle + 59) // 60} 分钟），如确认卡死可点“取消”")
        else:
            t["stalled"] = False


def stall_watch() -> None:
    while True:
        time.sleep(60)
        check_stalls()


def queue_worker() -> None:
    while True:
        time.sleep(2)
        with QUEUE_LOCK:
            if not QUEUE:
                continue
            busy = any(t.get("status") == "running" and
                       t.get("action") not in ("check", "verify")
                       for t in TASKS.values())
            if busy:
                continue
            item = QUEUE.pop(0)
        job = next((j for j in JOBS if j["id"] == item["job_id"]), None)
        if not job:
            app_log(f"队列任务跳过：任务对已不存在 {item.get('job_name')}", "警告")
            continue
        app_log(f"队列开始执行：{job['name']} / {ACTION_NAMES.get(item['action'], item['action'])}")
        task = new_task(job, item["action"])
        BUS.publish({"type": "queue_start", "task": task["id"], "job": job["id"],
                     "action": item["action"]})
        try:
            task_thread(task, job, item["action"], item)
        except Exception as e:
            log_line(task, f"[{now()}] 异常：{e}")
            finish(task, "failed", str(e))


load_journal()


# ------------------------------------------------------------------ 事件总线
class Bus:
    def __init__(self) -> None:
        self.subs: set = set()
        self.lock = threading.Lock()

    def subscribe(self) -> queue.Queue:
        qq: queue.Queue = queue.Queue(maxsize=2000)
        with self.lock:
            self.subs.add(qq)
        return qq

    def unsubscribe(self, qq: queue.Queue) -> None:
        with self.lock:
            self.subs.discard(qq)

    def publish(self, event: Dict[str, Any]) -> None:
        data = json.dumps(event, ensure_ascii=False)
        with self.lock:
            subs = list(self.subs)
        for qq in subs:
            try:
                qq.put_nowait(data)
            except queue.Full:
                pass


BUS = Bus()


# ------------------------------------------------------------------ SSH
class Session:
    def __init__(self, host: str, port: int, user: str, password: str = "",
                 key_path: str = "", passphrase: str = "", trust_new: bool = True,
                 become_root: bool = False, root_password: str = ""):
        self.host, self.port, self.user = host, int(port), user
        self.login_user = user
        self.become_root = become_root
        self.root_password = root_password
        self.client = paramiko.SSHClient()
        self.client.load_system_host_keys()
        host_key = f"[{host}]:{port}" if int(port) != 22 else host
        prev = paramiko.HostKeys()
        if KNOWN_HOSTS.exists():
            try:
                prev.load(str(KNOWN_HOSTS))
                self.client.load_host_keys(str(KNOWN_HOSTS))
            except Exception:
                pass
        self.client.set_missing_host_key_policy(
            paramiko.RejectPolicy() if prev.lookup(host_key) else paramiko.AutoAddPolicy())
        self.client.connect(
            host, port=int(port), username=user,
            password=password or None,
            key_filename=key_path or None,
            passphrase=passphrase or None,
            timeout=15, banner_timeout=25, auth_timeout=20,
            look_for_keys=(not password and not key_path),
            allow_agent=False,
        )
        self.client.get_transport().set_keepalive(30)
        key = self.client.get_transport().get_remote_server_key()
        self.fingerprint = key.get_fingerprint().hex()
        prev = paramiko.HostKeys()
        if KNOWN_HOSTS.exists():
            try:
                prev.load(str(KNOWN_HOSTS))
            except Exception:
                pass
        prev.add(host_key, key.get_name(), key)
        prev.save(str(KNOWN_HOSTS))
        os.chmod(KNOWN_HOSTS, 0o600)
        self.lock = threading.Lock()

    def close(self) -> None:
        try:
            self.client.close()
        except Exception:
            pass

    def _alive(self) -> None:
        t = self.client.get_transport()
        if t is None or not t.is_active():
            raise RuntimeError("SSH 连接已断开，请重新连接主机")

    def _open_su(self, cmd: str, timeout: int = 20):
        chan = self.client.get_transport().open_session()
        chan.get_pty(width=220, height=60)
        chan.exec_command(f"su - root -c {q(cmd)}")
        buf = ""
        sent = False
        start = time.time()
        while time.time() - start < timeout:
            if chan.recv_ready():
                buf += chan.recv(65536).decode("utf-8", "replace")
            if not sent and re.search(r"(?i)(password|密码)\s*[:：]\s*$", buf):
                chan.send(self.root_password + "\n")
                sent = True
                buf = re.sub(r"(?i)(password|密码)\s*[:：]\s*$", "", buf)
                break
            if chan.exit_status_ready() and not chan.recv_ready():
                break
            if not sent and buf.strip():
                break
            time.sleep(0.05)
        return chan, buf

    def _run_su(self, cmd: str, timeout: int = 120) -> Dict[str, Any]:
        with self.lock:
            chan, buf = self._open_su(cmd, timeout=min(30, timeout))
            start = time.time()
            while True:
                while chan.recv_ready():
                    buf += chan.recv(65536).decode("utf-8", "replace")
                if chan.exit_status_ready():
                    while chan.recv_ready():
                        buf += chan.recv(65536).decode("utf-8", "replace")
                    break
                if time.time() - start > timeout:
                    try: chan.close()
                    except Exception: pass
                    return {"rc": -1, "out": buf.replace("\r", ""),
                            "err": f"命令执行超时（{timeout}s）"}
                time.sleep(0.05)
            rc = chan.recv_exit_status()
            text = buf.replace("\r", "")
            return {"rc": rc, "out": text, "err": text if rc != 0 else ""}

    def run(self, cmd: str, timeout: int = 120) -> Dict[str, Any]:
        self._alive()
        if self.become_root:
            return self._run_su(cmd, timeout)
        with self.lock:
            _, out, err = self.client.exec_command(cmd, timeout=timeout)
            out_data = out.read().decode("utf-8", "replace")
            err_data = err.read().decode("utf-8", "replace")
            rc = out.channel.recv_exit_status()
            return {"rc": rc, "out": out_data, "err": err_data}

    def write_text(self, path: str, content: str) -> None:
        if not self.become_root:
            sftp = self.client.open_sftp()
            with sftp.file(path, "w") as f:
                f.write(content)
            sftp.close()
            return
        data = base64.b64encode(content.encode("utf-8")).decode("ascii")
        r = self.run(f"mkdir -p {q(posixpath.dirname(path))}; "
                     f"printf %s {q(data)} | base64 -d > {q(path)}")
        if r["rc"] != 0:
            raise RuntimeError(f"写入 {path} 失败：{r['err'] or r['out']}")

    def stream(self, cmd: str, on_line, cancel: threading.Event,
               pidfile: str = "") -> int:
        self._alive()
        if self.become_root:
            return self._stream_su(cmd, on_line, cancel, pidfile)
        chan = self.client.get_transport().open_session()
        chan.exec_command(cmd)
        buf = ""
        while True:
            if cancel.is_set():
                try:
                    chan.close()
                except Exception:
                    pass
                if pidfile:
                    try:
                        self.run(
                            f"p=$(cat {q(pidfile)} 2>/dev/null); "
                            f"[ -n \"$p\" ] && kill -TERM -$p 2>/dev/null; "
                            f"rm -f {q(pidfile)}", timeout=10)
                    except Exception:
                        pass
                return -1
            got = False
            while chan.recv_ready():
                data = chan.recv(65536).decode("utf-8", "replace")
                buf += data
                got = True
            while chan.recv_stderr_ready():
                data = chan.recv_stderr(65536).decode("utf-8", "replace")
                buf += data
                got = True
            if got:
                parts = re.split(r"[\r\n]", buf)
                buf = parts.pop()
                for line in parts:
                    if line.strip():
                        on_line(line)
                continue
            if chan.exit_status_ready():
                rc = chan.recv_exit_status()
                if buf.strip():
                    on_line(buf)
                if pidfile:
                    try:
                        self.run(f"rm -f {q(pidfile)}", timeout=5)
                    except Exception:
                        pass
                return rc
            time.sleep(0.05)


    def _stream_su(self, cmd: str, on_line, cancel: threading.Event,
                   pidfile: str = "") -> int:
        chan, pre = self._open_su(cmd, timeout=30)
        buf = pre
        def feed():
            nonlocal buf
            parts = re.split(r"[\r\n]", buf)
            buf = parts.pop()
            for line in parts:
                if line.strip():
                    on_line(line)
        feed()
        while True:
            if cancel.is_set():
                try: chan.close()
                except Exception: pass
                if pidfile:
                    try:
                        self.run(f"p=$(cat {q(pidfile)} 2>/dev/null); "
                                 f"[ -n \"$p\" ] && kill -TERM -$p 2>/dev/null; "
                                 f"rm -f {q(pidfile)}", timeout=15)
                    except Exception:
                        pass
                return -1
            got = False
            while chan.recv_ready():
                buf += chan.recv(65536).decode("utf-8", "replace")
                got = True
            if got:
                feed()
                continue
            if chan.exit_status_ready():
                while chan.recv_ready():
                    buf += chan.recv(65536).decode("utf-8", "replace")
                feed()
                if buf.strip():
                    on_line(buf)
                rc = chan.recv_exit_status()
                if pidfile:
                    try: self.run(f"rm -f {q(pidfile)}", timeout=10)
                    except Exception: pass
                return rc
            time.sleep(0.05)


def require_ssh() -> Session:
    if SSH is None:
        raise HTTPException(400, "尚未连接主机")
    return SSH


def probe_path(path: str) -> Dict[str, Any]:
    s = require_ssh()
    p = path.rstrip("/") or "/"
    res: Dict[str, Any] = {"path": p}
    r = s.run(f"test -d {q(p)}; echo $?")
    res["exists"] = r["out"].strip() == "0"
    if not res["exists"]:
        res["reason"] = "目录不存在"
        return res
    r = s.run(f"findmnt -n -o SOURCE,FSTYPE,TARGET,OPTIONS -T {q(p)}")
    line = r["out"].strip()
    if line:
        parts = line.split()
        res["device"] = parts[0]
        res["fstype"] = parts[1] if len(parts) > 1 else ""
        res["mountpoint"] = parts[2] if len(parts) > 2 else ""
        res["options"] = " ".join(parts[3:])
    r = s.run(f"mountpoint -q {q(p)}; echo $?")
    res["is_mount"] = r["out"].strip() == "0"
    r = s.run(f"df -B1 --output=size,used,avail -- {q(p)} | tail -1")
    try:
        size, used, avail = [int(x) for x in r["out"].split()[:3]]
        res.update(size=size, used=used, avail=avail)
    except Exception:
        res.update(size=0, used=0, avail=0)
    r = s.run("findmnt -n -o SOURCE -T / 2>/dev/null")
    res["root_device"] = r["out"].strip()
    return res


def switch_check(src: Dict[str, Any], dst: Dict[str, Any]) -> Dict[str, Any]:
    blockers: List[str] = []
    sm = src.get("mountpoint") or src["path"]
    dm = dst.get("mountpoint") or dst["path"]
    if not src.get("exists") or not dst.get("exists"):
        blockers.append("目录不存在")
    if src.get("device") and src["device"] == dst.get("device"):
        blockers.append("源与目标在同一设备上，切换无意义")
    if sm in SYSTEM_MOUNTS:
        blockers.append(f"源挂载点 {sm} 属于系统路径，禁止切换")
    if dst.get("device") and dst["device"] == dst.get("root_device"):
        blockers.append("目标目录在根文件系统上，不能作为切换目标")
    if not dst.get("is_mount") and dst.get("mountpoint") in SYSTEM_MOUNTS:
        blockers.append("目标目录不是独立挂载点")
    return {"ok": not blockers, "blockers": blockers, "src_mount": sm, "dst_mount": dm}


def busy_pids(s: "Session", mountpoint: str):
    r = s.run(f"fuser -m {q(mountpoint)} 2>/dev/null")
    tail = r["out"].split(":", 1)[-1] if ":" in r["out"] else r["out"]
    return sorted(set(re.findall(r"\d+", tail)))


def log_busy(task: Dict[str, Any], s: "Session", mountpoint: str, label: str):
    pids = busy_pids(s, mountpoint)
    if not pids:
        return []
    tlog(task, f"{label}挂载点 {mountpoint} 正被进程占用：", "警告")
    rr = s.run("ps -o pid=,comm=,args= -p " + ",".join(pids) + " 2>/dev/null")
    for line in rr["out"].splitlines()[:10]:
        tlog(task, f"  {line.strip()}", "警告")
    tlog(task, f"如果其中有停在 {mountpoint} 目录的终端，请执行 cd / 或关闭该终端后重试。",
         "提示")
    return pids


def umount_retry(s: "Session", mountpoint: str, tries: int = 3):
    r = None
    for i in range(tries):
        r = s.run(f"umount {q(mountpoint)}")
        if r["rc"] == 0:
            return r
        if i < tries - 1:
            time.sleep(1)
    return r


def ensure_mount(s: "Session", device: str, mountpoint: str) -> bool:
    r = s.run(f"findmnt -n -o SOURCE -T {q(mountpoint)} 2>/dev/null")
    if r["out"].strip() == device:
        return True
    r = s.run(f"mount {q(device)} {q(mountpoint)}")
    if r["rc"] != 0:
        return False
    r = s.run(f"findmnt -n -o SOURCE -T {q(mountpoint)} 2>/dev/null")
    return r["out"].strip() == device


def human(n: int) -> str:
    v = float(n or 0)
    for u in ("B", "KiB", "MiB", "GiB", "TiB"):
        if v < 1024 or u == "TiB":
            return f"{v:.2f} {u}" if u != "B" else f"{int(v)} B"
        v /= 1024
    return f"{v:.2f} TiB"


def capacity_check(job: Dict[str, Any]) -> Dict[str, Any]:
    src = counts(job["src"])
    dst = counts(job["dst"])
    p = probe_path(job["dst"])
    avail = int(p.get("avail") or 0)
    delta = max(int(src["bytes"]) - int(dst["bytes"]), 0)
    # 全量：目标为空时按源大小估算；增量：按“源 - 目标”的待传量估算，下限为源大小的 5%
    need_full = int(src["bytes"] * 1.1)
    incr_base = max(delta, int(src["bytes"] * 0.05), 1)
    need_incr = int(incr_base * 1.1)
    return {
        "src": src, "dst": dst, "avail": avail,
        "need_full": need_full, "need_incr": need_incr,
        "enough_full": avail >= need_full,
        "enough_incr": avail >= need_incr,
        "dst_mount": p.get("mountpoint"), "dst_device": p.get("device"),
        "dst_fstype": p.get("fstype"),
    }


COUNTS_CACHE: Dict[str, tuple] = {}


def invalidate_counts(*paths: str) -> None:
    for p in paths:
        COUNTS_CACHE.pop(p.rstrip("/"), None)


def counts(path: str) -> Dict[str, int]:
    key = path.rstrip("/")
    hit = COUNTS_CACHE.get(key)
    if hit and time.time() - hit[0] < 10:
        return dict(hit[1])
    s = require_ssh()
    p = norm_dir(path)
    r = s.run(
        f"find {q(p)} -xdev -type f ! -path '*/.rsync-partial/*' -printf 'x\\n' | wc -l",
        timeout=1800)
    n = int(r["out"].strip() or 0)
    r = s.run(
        f"find {q(p)} -xdev -type f ! -path '*/.rsync-partial/*' -printf '%s\\n' "
        f"| awk '{{s+=$1}} END{{printf \"%.0f\", s+0}}'", timeout=1800)
    try:
        b = int(float(r["out"].strip() or 0))
    except Exception:
        b = 0
    res = {"files": n, "bytes": b}
    COUNTS_CACHE[key] = (time.time(), res)
    return res


def rsync_cmd(src: str, dst: str, delete: bool = False, checksum: bool = False,
              dry: bool = False, progress: bool = False) -> str:
    parts = list(RSYNC_BASE)
    if checksum:
        parts.append("--checksum")
    if delete:
        parts.append("--delete-after")
    if dry:
        parts += ["--dry-run", "--delete", "--itemize-changes"]
    elif progress:
        parts += ["--info=progress2", "--out-format=%t %i %n%L"]
    parts += [norm_dir(src), norm_dir(dst)]
    return " ".join(shlex.quote(x) for x in parts)


def verify_job(job: Dict[str, Any], checksum: bool = True,
               task: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    s = require_ssh()
    if task:
        tlog(task, "开始一致性校验：只读比对，不传输、不删除任何数据。", "校验")
        if checksum:
            tlog(task, "校验方式：按文件内容逐字节比较，可以发现大小和时间相同但内容不同的文件。",
                 "校验")
        else:
            tlog(task, "校验方式：按文件大小和修改时间快速比对；正式切换前会再做内容校验。",
                 "校验")
    r = s.run(rsync_cmd(job["src"], job["dst"], dry=True, checksum=checksum),
              timeout=3600)
    out = r["out"]
    pending = sum(1 for ln in out.splitlines() if ITEM_RE.match(ln))
    deleting = [ln for ln in out.splitlines() if ln.startswith("*deleting")]
    if task:
        if r["rc"] not in (0, 24):
            tlog(task, f"校验命令返回码 {r['rc']}，结果可能不完整。", "警告")
        if pending == 0 and not deleting:
            tlog(task, "校验结果：源与目标完全一致（落后 0，多余 0）。", "完成")
        else:
            tlog(task, f"校验结果：目标落后 {pending} 个，目标多余 {len(deleting)} 个。",
                 "警告")
    return {
        "rc": r["rc"],
        "pending": pending,
        "deleting": len(deleting),
        "deleting_sample": deleting[:50],
        "raw": out[-4000:],
    }


# ------------------------------------------------------------------ 日志
ACTION_NAMES = {
    "check": "检查（只读）",
    "full": "全量同步",
    "incr": "增量同步（镜像删除）",
    "incr_delete": "增量同步（镜像删除）",
    "verify": "一致性校验（只读）",
    "cutover_preview": "切换预检（只读）",
    "cutover": "目录切换",
    "rollback": "回滚",
}
ACTION_HINTS = {
    "check": "只读取目录、差异、容量和切换条件，不修改任何数据。",
    "full": "目标目录必须为空；把源目录完整复制到目标，结束后按文件内容校验。",
    "incr": "只传输有差异的文件；目标端多余文件会被删除；按文件内容校验，确保与源完全一致。",
    "verify": "只读比对源和目标，不传输、不删除任何数据。",
    "cutover_preview": "只读检查挂载、差异和 fstab 候选；采用快速比对，正式切换前会再做内容校验。",
    "cutover": "最终同步并严格校验后，把目标设备挂到源路径，并更新 /etc/fstab。",
    "rollback": "把源设备挂回原路径，并把目标设备恢复到原目标路径。",
}

APP_LOG_LOCK = threading.Lock()


def app_log(msg: str, level: str = "信息") -> None:
    line = f"[{now()}] [{level}] {msg}"
    try:
        p = LOGS / f"app-{datetime.now().strftime('%Y%m%d')}.log"
        with APP_LOG_LOCK, open(p, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def tlog(task: Dict[str, Any], msg: str, level: str = "") -> None:
    tag = f"[{level}] " if level else ""
    log_line(task, f"[{now()}] {tag}{msg}")


def step(task: Dict[str, Any], i: int, n: int, title: str) -> None:
    tlog(task, f"步骤 {i}/{n}：{title}", "步骤")


def failure_hint(message: str) -> str:
    if "目标目录非空" in message or "拒绝全量" in message:
        return "目标目录已有数据：首次复制请先清空目标，或改用“增量（镜像）”。"
    if "空间不足" in message:
        return "目标空间不足：请清理目标端或更换目标目录后重试。"
    if "切换记录" in message:
        return "缺少切换记录：请人工核对当前挂载设备，不要盲目回滚。"
    if "该任务对已切换" in message or "只有“回滚”" in message:
        return "该任务对已经切换：只有“回滚”可以继续操作。"
    if "进程占用" in message:
        return "挂载点仍有进程占用：请先停止相关业务进程再操作。"
    if "不可切换" in message or "拒绝切换" in message or "禁止切换" in message:
        return "当前目录不满足切换条件：请根据上面的原因检查挂载点与设备。"
    if "校验" in message:
        return "校验未通过：请检查源端是否仍在写入，或网络/存储是否异常。"
    return "请根据上面的失败原因检查源/目标挂载、网络、空间或权限，修复后重新执行。"


def _progress_line(task: Dict[str, Any], pct: int, nbytes: int, speed: str) -> None:
    used = int(time.time() - task.get("started_ts", time.time()))
    tlog(task, f"传输进度 {pct}%：已传 {human(nbytes)}，速度 {speed or '未知'}，"
               f"任务已用时 {used} 秒", "进度")


# ------------------------------------------------------------------ 任务执行
def new_task(job: Dict[str, Any], action: str) -> Dict[str, Any]:
    tid = uuid.uuid4().hex[:12]
    d = LOGS / datetime.now().strftime("%Y%m%d-%H%M%S")
    d.mkdir(parents=True, exist_ok=True)
    task = {
        "id": tid, "job": job["id"], "job_name": job["name"], "action": action,
        "status": "running", "started": now(), "started_ts": time.time(),
        "log": str(d / f"{job['name']}-{action}-{tid}.log"),
        "pct": 0, "bytes": 0, "speed": "", "cancel": threading.Event(),
        "message": "", "last_change": time.time(), "stalled": False,
        "pidfile": "", "job_name": job["name"],
    }
    with STATE_LOCK:
        TASKS[tid] = task
    task["action_name"] = ACTION_NAMES.get(action, action)
    task["del_count"] = 0
    task["last_pct"] = -1
    task["last_beat"] = 0.0
    open(task["log"], "w", encoding="utf-8").close()
    tlog(task, "=" * 58)
    tlog(task, f"任务开始：{task['action_name']}", "开始")
    tlog(task, f"任务编号：{tid}    任务对：{job['name']}")
    tlog(task, f"源目录：{job['src']}")
    tlog(task, f"目标目录：{job['dst']}")
    if SSH is not None:
        tlog(task, f"执行主机：{SSH.user}@{SSH.host}:{SSH.port}")
    tlog(task, f"开始时间：{task['started']}")
    tlog(task, f"执行说明：{ACTION_HINTS.get(action, '')}")
    tlog(task, "-" * 58)
    app_log(f"任务开始 {tid}：{job['name']} / {task['action_name']} / "
            f"{job['src']} -> {job['dst']}")
    save_journal(True)
    return task


def log_line(task: Dict[str, Any], line: str) -> None:
    try:
        task["log_bytes"] = int(task.get("log_bytes", 0)) + len(line) + 1
        if task["log_bytes"] > LOG_MAX_BYTES:
            p = Path(task["log"])
            try:
                os.replace(p, str(p) + ".1")
            except Exception:
                pass
            task["log_bytes"] = 0
            with open(p, "a", encoding="utf-8") as f:
                f.write(f"[{now()}] 日志超过 {LOG_MAX_BYTES} 字节，已轮转到 {p.name}.1\n")
        with open(task["log"], "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass
    BUS.publish({"type": "log", "task": task.get("id"), "job": task.get("job"), "line": line})


def publish_progress(task: Dict[str, Any], pct: int, nbytes: int, speed: str) -> None:
    if nbytes > int(task.get("bytes") or 0):
        task["last_change"] = time.time()
    task.update(pct=pct, bytes=nbytes, speed=speed)
    BUS.publish({"type": "progress", "task": task["id"], "job": task["job"],
                 "pct": pct, "bytes": nbytes, "speed": speed})
    save_journal()


def finish(task: Dict[str, Any], status: str, message: str = "",
           result: Optional[Dict[str, Any]] = None) -> None:
    CUTOVER_CACHE.pop(task.get("job"), None)
    task["status"] = status
    if result is not None:
        task["result"] = result
    task["ended"] = now()
    task["elapsed"] = int(time.time() - task["started_ts"])
    task["message"] = message
    label = {"done": "成功", "failed": "失败", "cancelled": "已取消"}.get(status, status)
    tlog(task, "-" * 58)
    tlog(task, f"任务结束：{label}", {"done": "完成", "failed": "失败",
                                      "cancelled": "警告"}.get(status, "信息"))
    tlog(task, f"耗时：{task['elapsed']} 秒")
    if message:
        tlog(task, f"结果说明：{message}")
    if isinstance(result, dict):
        if result.get("pending") is not None or result.get("deleting") is not None:
            tlog(task, f"源目标差异：落后 {result.get('pending', '-')} 个，"
                       f"目标多余 {result.get('deleting', '-')} 个")
    tlog(task, f"日志文件：{task['log']}")
    if status == "failed":
        tlog(task, f"建议：{failure_hint(message)}", "提示")
    tlog(task, "=" * 58)
    app_log(f"任务结束 {task['id']}：{label} / 耗时 {task['elapsed']} 秒 / {message[:160]}")
    BUS.publish({"type": "done", "task": task["id"], "job": task["job"],
                 "action": task.get("action"),
                 "status": status, "message": message, "elapsed": task["elapsed"],
                 "result": task.get("result")})
    append_history({
        "time": task["started"], "job": task["job_name"], "job_id": task.get("job"),
        "action": task["action"],
        "status": status, "elapsed": task["elapsed"], "message": message[:200],
    })
    job = next((j for j in JOBS if j["id"] == task.get("job")), None)
    if job:
        invalidate_counts(job["src"], job["dst"])
    save_journal(True)
    with STATE_LOCK:
        finished = [x for x in TASKS.values() if x.get("status") != "running"]
        finished.sort(key=lambda x: x.get("started_ts", 0))
        for old in finished[:-100]:
            TASKS.pop(old["id"], None)


def run_sync(task: Dict[str, Any], job: Dict[str, Any], delete: bool,
             checksum: bool) -> int:
    s = require_ssh()
    base = rsync_cmd(job["src"], job["dst"], delete=delete,
                     checksum=checksum, progress=True)
    pidfile = f"/tmp/.migrator-{task['id']}.pid"
    task["pidfile"] = pidfile
    inner = f"echo $$ > {q(pidfile)}; exec {base}"
    cmd = f"setsid -w sh -c {q(inner)}"
    tlog(task, f"同步模式：{'镜像同步（会删除目标端多余文件）' if delete else '复制（不删除目标端文件）'}",
         "同步")
    tlog(task, f"差异判断：{'按文件内容逐字节校验（较慢但准确）' if checksum else '按文件大小和修改时间'}",
         "同步")
    tlog(task, f"源：{job['src']}  →  目标：{job['dst']}", "同步")
    tlog(task, "正在启动 rsync 传输进程…", "同步")
    t0 = time.time()
    rc = -1
    for attempt in range(1, 4):
        rc = s.stream(cmd, lambda ln: _on_rsync_line(task, ln, 0.0),
                      task["cancel"], pidfile)
        if rc == 0:
            break
        if rc == 24 and attempt < 3:
            tlog(task, f"第 {attempt} 次重试：源端有文件在传输过程中消失"
                       f"（rsync 返回码 24），3 秒后自动重试。", "警告")
            time.sleep(3)
            continue
        break
    used = int(time.time() - t0)
    if rc == 0:
        if task.get("bytes"):
            _progress_line(task, 100, int(task["bytes"]), task.get("speed") or "")
        tlog(task, f"rsync 传输完成，返回码 0，用时 {used} 秒，"
                   f"累计传输 {human(task.get('bytes', 0))}。", "完成")
    elif rc == -1:
        tlog(task, "rsync 已被停止，目标端保留已传输的部分数据。", "警告")
    elif rc == 24:
        tlog(task, f"rsync 返回码 24：源端文件在传输过程中消失，"
                   f"已重试 3 次仍未完成。", "失败")
    else:
        tlog(task, f"rsync 异常结束，返回码 {rc}，用时 {used} 秒。", "失败")
    if task.get("del_count"):
        tlog(task, f"本次共删除目标端多余文件 {task['del_count']} 个。", "信息")
    return rc


def _on_rsync_line(task: Dict[str, Any], line: str, last: float) -> None:
    m = PROGRESS_RE.match(line)
    if m:
        pct = int(m.group(2))
        nbytes = int(m.group(1).replace(",", ""))
        speed = m.group(3)
        publish_progress(task, pct, nbytes, speed)
        nowts = time.time()
        milestone = (pct // 10) * 10
        if milestone > int(task.get("last_pct", -1)):
            task["last_pct"] = milestone
            task["last_beat"] = nowts
            _progress_line(task, pct, nbytes, speed)
        elif nowts - float(task.get("last_beat", 0)) >= 60:
            task["last_beat"] = nowts
            _progress_line(task, pct, nbytes, speed)
        return
    if "*deleting" in line:
        path = line.split("*deleting", 1)[1].strip()
        task["del_count"] = int(task.get("del_count", 0)) + 1
        if task["del_count"] <= 200:
            tlog(task, f"删除目标端多余文件：{path}", "删除")
        elif task["del_count"] == 201:
            tlog(task, "删除项较多，后续不再逐条显示，任务结束会汇总删除数量。", "信息")
        return
    if "rsync:" in line or "error" in line.lower():
        tlog(task, f"rsync 输出：{line}", "警告")


def preview_thread(task: Dict[str, Any], job: Dict[str, Any]) -> None:
    try:
        s = require_ssh()
        step(task, 1, 4, "检查目录与挂载")
        src = probe_path(job["src"])
        dst = probe_path(job["dst"])
        tlog(task, f"源：设备 {src.get('device')}，类型 {src.get('fstype')}，"
                   f"挂载点 {src.get('mountpoint')}")
        tlog(task, f"目标：设备 {dst.get('device')}，类型 {dst.get('fstype')}，"
                   f"挂载点 {dst.get('mountpoint')}")

        step(task, 2, 4, "检查是否满足切换条件")
        sw = switch_check(src, dst)
        busy = False
        for mp, label in ((sw["src_mount"], "源"), (sw["dst_mount"], "目标")):
            pids = log_busy(task, s, mp, label)
            if pids:
                busy = True
                sw["blockers"].append(f"{label}挂载点 {mp} 被进程占用"
                                      f"（PID {'、'.join(pids)}）")
        if not busy:
            tlog(task, "源、目标两个挂载点都没有进程占用。", "完成")
        sw["ok"] = not sw["blockers"]
        if sw["ok"]:
            tlog(task, f"满足切换条件：切换单位为 {sw['src_mount']}，"
                       f"原目标挂载点为 {sw['dst_mount']}。", "完成")
        else:
            for b in sw["blockers"]:
                tlog(task, f"不能切换：{b}", "警告")

        step(task, 3, 4, "比对源与目标差异")
        v = verify_job(job, checksum=False, task=task)

        step(task, 4, 4, "生成切换预览")
        smount = sw["src_mount"]
        rr = s.run(
            f"grep -E '^[^#][^[:space:]]*[[:space:]]+{q(smount)}[[:space:]]' /etc/fstab | head -1")
        current = rr["out"].strip()
        proposed = f"{dst.get('device')} {smount} {dst.get('fstype') or 'xfs'} defaults 0 0"
        tlog(task, f"fstab 当前条目：{current or '无'}")
        tlog(task, f"fstab 候选条目：{proposed}")
        result = {"src": src, "dst": dst, "switch": sw, "verify": v,
                  "fstab_current": current, "fstab_proposed": proposed}
        if sw["ok"]:
            tlog(task, "预检完成，可以进入切换确认。", "完成")
            finish(task, "done", "预检完成，可以切换", result)
        else:
            tlog(task, "预检完成，但当前不满足切换条件，切换按钮会被禁用。", "警告")
            finish(task, "done", "预检完成，但存在不可切换项", result)
    except Exception as e:
        tlog(task, f"预检过程中出现异常：{type(e).__name__}: {e}", "失败")
        finish(task, "failed", str(e))


def task_thread(task: Dict[str, Any], job: Dict[str, Any], action: str,
                options: Dict[str, Any]) -> None:
    try:
        if action in ("full", "incr", "incr_delete", "verify") and job_cutover(job, True):
            tlog(task, f"该任务对已经切换，不能再执行“{ACTION_NAMES.get(action, action)}”。",
                 "失败")
            finish(task, "failed", "该任务对已切换，请先回滚")
            return
        if action == "check":
            _do_check(task, job)
        elif action in ("full", "incr", "incr_delete"):
            mirror = action in ("incr", "incr_delete")
            step(task, 1, 5, "准备目标目录")
            tlog(task, f"检查目标目录是否存在：{job['dst']}")
            require_ssh().run(f"mkdir -p {q(norm_dir(job['dst']))}")
            tlog(task, "目标目录已就绪。", "完成")
            if not mirror:
                tlog(task, "全量同步要求目标目录为空，正在检查…")
                r = require_ssh().run(
                    f"find {q(norm_dir(job['dst']))} -mindepth 1 -maxdepth 1 -print -quit")
                if r["out"].strip():
                    tlog(task, "目标目录不是空的，为避免覆盖已有数据，全量同步已停止。", "失败")
                    tlog(task, "如需让目标与源完全一致，请改用“增量（镜像）”，"
                               "它会删除目标端多余文件。", "提示")
                    finish(task, "failed", "目标目录非空，拒绝全量")
                    return
                tlog(task, "目标目录为空，符合全量要求。", "完成")
            else:
                tlog(task, "增量采用镜像模式：目标目录可以非空，"
                           "目标端多余文件会在传输完成后删除。", "信息")

            step(task, 2, 5, "检查目标空间")
            cap = capacity_check(job)
            need = cap["need_full"] if not mirror else cap["need_incr"]
            enough = cap["enough_full"] if not mirror else cap["enough_incr"]
            tlog(task, f"源目录：{cap['src']['files']} 个文件，{human(cap['src']['bytes'])}")
            tlog(task, f"目标目录：{cap['dst']['files']} 个文件，{human(cap['dst']['bytes'])}")
            if not mirror:
                tlog(task, f"全量预计需要：{human(need)}（源大小 + 10% 余量）")
            else:
                delta = max(int(cap['src']['bytes']) - int(cap['dst']['bytes']), 0)
                if delta > 0:
                    tlog(task, f"源目标差值约：{human(delta)}；本次预计需要：{human(need)}"
                               f"（差值 + 10% 余量）")
                else:
                    tlog(task, f"源目标字节差为 0 或目标更大，按源大小的 5% 兜底估算："
                               f"本次预计需要 {human(need)}（已含 10% 余量）")
            tlog(task, f"目标可用空间：{human(cap['avail'])}")
            if not enough:
                tlog(task, f"空间不足：需要 {human(need)}，可用只有 {human(cap['avail'])}。",
                     "失败")
                finish(task, "failed",
                       f"目标空间不足：可用 {human(cap['avail'])} < 需要 {human(need)}")
                return
            tlog(task, "空间充足，可以继续。", "完成")

            step(task, 3, 5, "开始同步数据")
            rc = run_sync(task, job, delete=mirror, checksum=True)
            if rc != 0 and task["cancel"].is_set():
                reason = task.get("abort_reason")
                if reason:
                    tlog(task, f"任务被判定为卡死并自动终止：{reason}", "警告")
                    if STALL_RETRY and not task.get("retried"):
                        task["retried"] = True
                        with QUEUE_LOCK:
                            QUEUE.append({"id": uuid.uuid4().hex[:8], "job_id": job["id"],
                                          "job_name": job["name"], "action": action,
                                          "checksum": bool(options.get("checksum"))})
                        tlog(task, "已自动重新排队，稍后会再试一次。", "信息")
                    finish(task, "failed", reason)
                else:
                    tlog(task, "已收到取消请求，同步停止。", "警告")
                    finish(task, "cancelled", "已取消")
                return
            if rc != 0:
                tlog(task, f"同步失败，rsync 返回码 {rc}。", "失败")
                finish(task, "failed", f"rsync 退出码 {rc}")
                return

            step(task, 4, 5, "一致性校验")
            v = verify_job(job, task=task)
            step(task, 5, 5, "汇总结果")
            if v["pending"] == 0 and v["deleting"] == 0:
                tlog(task, "同步完成：源与目标完全一致。", "完成")
            else:
                tlog(task, f"同步后仍有差异：落后 {v['pending']} 个，"
                           f"目标多余 {v['deleting']} 个，请检查源端是否仍在写入。", "警告")
            publish_progress(task, 100, task.get("bytes", 0), "")
            finish(task, "done",
                   f"落后 {v['pending']} / 多余 {v['deleting']}",
                   {"pending": v["pending"], "deleting": v["deleting"]})
        elif action == "verify":
            step(task, 1, 2, "读取目录信息")
            sc = counts(job["src"])
            dc = counts(job["dst"])
            tlog(task, f"源目录：{sc['files']} 个文件，{human(sc['bytes'])}")
            tlog(task, f"目标目录：{dc['files']} 个文件，{human(dc['bytes'])}")
            step(task, 2, 2, "一致性校验")
            v = verify_job(job, task=task)
            for ln in v["deleting_sample"][:30]:
                path = ln.split(None, 1)[1].strip() if len(ln.split(None, 1)) > 1 else ln
                tlog(task, f"目标端多余文件：{path}", "删除")
            if len(v["deleting_sample"]) > 30:
                tlog(task, "多余文件较多，日志仅显示前 30 个。", "信息")
            finish(task, "done",
                   f"落后 {v['pending']} / 多余 {v['deleting']}",
                   {"pending": v["pending"], "deleting": v["deleting"]})
        else:
            tlog(task, f"未知操作：{action}", "失败")
            finish(task, "failed", "未知动作")
    except Exception as e:
        tlog(task, f"执行过程中出现异常：{type(e).__name__}: {e}", "失败")
        finish(task, "failed", str(e))


def _do_check(task: Dict[str, Any], job: Dict[str, Any]) -> None:
    s = require_ssh()
    step(task, 1, 5, "检查目录与挂载")
    tlog(task, f"检查源目录：{job['src']}")
    src = probe_path(job["src"])
    if not src.get("exists"):
        tlog(task, "源目录不存在，无法继续检查。", "失败")
        finish(task, "failed", f"源目录不存在：{job['src']}")
        return
    tlog(task, f"检查目标目录：{job['dst']}")
    dst = probe_path(job["dst"])
    if not dst.get("exists"):
        tlog(task, f"目标目录不存在：{job['dst']}（执行同步时会自动创建）", "警告")
    tlog(task, f"源：设备 {src.get('device')}，类型 {src.get('fstype')}，"
               f"挂载点 {src.get('mountpoint')}"
               f"{'（本身是挂载点）' if src.get('is_mount') else '（不是独立挂载点）'}")
    tlog(task, f"目标：设备 {dst.get('device')}，类型 {dst.get('fstype')}，"
               f"挂载点 {dst.get('mountpoint')}"
               f"{'（本身是挂载点）' if dst.get('is_mount') else '（不是独立挂载点）'}")

    step(task, 2, 5, "统计文件数量和大小")
    sc = counts(job["src"])
    dc = counts(job["dst"])
    tlog(task, f"源目录：{sc['files']} 个文件，共 {human(sc['bytes'])}")
    tlog(task, f"目标目录：{dc['files']} 个文件，共 {human(dc['bytes'])}")

    r = s.run(f"find {q(norm_dir(job['dst']))} -mindepth 1 -maxdepth 1 -print -quit")
    empty = not r["out"].strip()
    if empty:
        tlog(task, "目标目录为空，适合做首次全量同步。", "信息")
    else:
        tlog(task, "目标目录已有数据，增量同步会删除目标端多余文件。", "信息")

    step(task, 3, 5, "比对源和目标差异")
    v = verify_job(job, task=task)

    step(task, 4, 5, "检查目标空间")
    cap = capacity_check(job)
    need = cap["need_full"] if empty else cap["need_incr"]
    enough = cap["enough_full"] if empty else cap["enough_incr"]
    label = "全量" if empty else "增量"
    tlog(task, f"按{'全量' if empty else '增量'}估算，本次需要约 {human(need)}；"
               f"目标可用 {human(cap['avail'])}。")
    if enough:
        tlog(task, "空间充足。", "完成")
    else:
        tlog(task, "空间不足，执行同步前需要先释放空间。", "警告")

    step(task, 5, 5, "检查切换条件")
    sw = switch_check(src, dst)
    if sw["ok"]:
        tlog(task, f"可以切换：切换时将把目标设备挂到 {sw['src_mount']}。", "完成")
    else:
        for b in sw["blockers"]:
            tlog(task, f"不能切换：{b}", "警告")
    finish(task, "done",
           f"落后 {v['pending']} / 多余 {v['deleting']}；"
           f"目标{'为空' if empty else '非空'}；"
           f"{label}需 {human(need)}，{'空间充足' if enough else '空间不足'}；"
           f"{'可切换' if sw['ok'] else '不可切换'}",
           {"pending": v["pending"], "deleting": v["deleting"],
            "empty": empty, "switchable": sw["ok"],
            "avail": cap["avail"], "need_full": cap["need_full"],
            "need_incr": cap["need_incr"],
            "enough_full": cap["enough_full"], "enough_incr": cap["enough_incr"]})


# ------------------------------------------------------------------ 切换
def _state_path(mountpoint: str) -> str:
    h = hashlib.md5(mountpoint.encode()).hexdigest()[:12]
    return f"/var/lib/migrator/cutover-{h}.json"


def save_cutover_state(s: "Session", mountpoint: str, src_dev: str,
                       dst_dev: str, fstype: str,
                       dst_mount: str = "") -> None:
    write_cutover_state(s, {"mountpoint": mountpoint, "src_dev": src_dev,
                            "dst_dev": dst_dev, "fstype": fstype,
                            "dst_mount": dst_mount, "time": now()})


def write_cutover_state(s: "Session", data: Dict[str, Any]) -> None:
    s.run("mkdir -p /var/lib/migrator")
    s.write_text(_state_path(data["mountpoint"]), json.dumps(data, ensure_ascii=False))


def read_cutover_state(s: "Session", mountpoint: str) -> Optional[Dict[str, Any]]:
    r = s.run(f"cat {q(_state_path(mountpoint))} 2>/dev/null")
    try:
        return json.loads(r["out"])
    except Exception:
        return None


def job_cutover(job: Dict[str, Any], refresh: bool = False) -> bool:
    """当前任务对是否处于已切换状态（切换完成且尚未回滚）。"""
    now_ts = time.time()
    hit = CUTOVER_CACHE.get(job["id"])
    if hit and not refresh and now_ts - hit[0] < 10:
        return hit[1]
    cut = False
    try:
        if SSH is not None:
            src = probe_path(job["src"])
            smount = src.get("mountpoint") or src["path"]
            st = read_cutover_state(SSH, smount)
            if st and not st.get("rolled_back") and src.get("device") == st.get("dst_dev"):
                cut = True
    except Exception:
        pass
    CUTOVER_CACHE[job["id"]] = (now_ts, cut)
    return cut


def fstab_rewrite(job: Dict[str, Any], new_dev: str, mountpoint: str, fstype: str) -> Dict[str, Any]:
    s = require_ssh()
    r = s.run("cat /etc/fstab")
    lines = r["out"].splitlines()
    kept: List[str] = []
    removed: List[str] = []
    for ln in lines:
        st = ln.strip()
        if not st or st.startswith("#"):
            kept.append(ln)
            continue
        try:
            fields = shlex.split(st)
        except Exception:
            kept.append(ln)
            continue
        if len(fields) >= 2 and fields[1].rstrip("/") == mountpoint.rstrip("/"):
            removed.append(ln)
            continue
        kept.append(ln)
    new_line = f"{new_dev} {mountpoint} {fstype} defaults 0 0"
    kept.append(new_line)
    content = "\n".join(kept).rstrip("\n") + "\n"
    ts = datetime.now().strftime("%Y%m%d-%H%M%S")
    s.run(f"cp -a /etc/fstab /etc/fstab.bak.{ts}")
    s.write_text("/etc/fstab", content)
    s.run("sync")
    return {"removed": removed, "added": new_line, "backup": f"/etc/fstab.bak.{ts}"}


def do_cutover(task: Dict[str, Any], job: Dict[str, Any], confirm: str,
               confirm_delete: str) -> None:
    s = require_ssh()
    if confirm != "CUTOVER":
        tlog(task, "没有收到 CUTOVER 确认，切换已取消。", "失败")
        finish(task, "failed", "未确认 CUTOVER")
        return
    step(task, 1, 8, "检查是否满足切换条件")
    src = probe_path(job["src"])
    dst = probe_path(job["dst"])
    tlog(task, f"源：设备 {src.get('device')}，挂载点 {src.get('mountpoint')}")
    tlog(task, f"目标：设备 {dst.get('device')}，挂载点 {dst.get('mountpoint')}")
    sw = switch_check(src, dst)
    if not sw["ok"]:
        for b in sw["blockers"]:
            tlog(task, f"不能切换：{b}", "失败")
        finish(task, "failed", "；".join(sw["blockers"]))
        return
    smount = sw["src_mount"]
    tlog(task, f"切换挂载点：{smount}；原目标挂载点：{sw['dst_mount']}", "完成")

    step(task, 2, 8, "检查挂载点是否被进程占用")
    busy = []
    for mp, label in ((smount, "源"), (sw["dst_mount"], "目标")):
        pids = log_busy(task, s, mp, label)
        if pids:
            busy.append(f"{label} {mp}（PID {'、'.join(pids)}）")
    if busy:
        tlog(task, "以下挂载点仍被进程占用，切换已停止：", "失败")
        for b in busy:
            tlog(task, f"  {b}", "失败")
        tlog(task, "请先停止相关进程或离开该目录的终端，再重新切换。", "提示")
        finish(task, "failed", "挂载点被进程占用：" + "；".join(busy))
        return
    tlog(task, "源、目标两个挂载点都没有进程占用，可以继续。", "完成")

    step(task, 3, 8, "切换前一致性校验")
    pre = verify_job(job, task=task)
    if pre["deleting"] and confirm_delete != "DELETE":
        tlog(task, f"目标端有 {pre['deleting']} 个多余文件，需要输入 DELETE 才会删除。",
             "失败")
        finish(task, "failed", f"目标端有 {pre['deleting']} 个多余文件，未确认 DELETE")
        return

    step(task, 4, 8, "执行最终同步")
    tlog(task, "为保证切换后数据完整，先做最后一次镜像同步。")
    rc = run_sync(task, job, delete=True, checksum=True)
    if rc != 0:
        tlog(task, f"最终同步失败，返回码 {rc}，切换已停止。", "失败")
        finish(task, "failed", f"最终同步失败 rc={rc}")
        return

    step(task, 5, 8, "严格一致性校验")
    v = verify_job(job, task=task)
    if v["pending"] or v["deleting"]:
        tlog(task, f"严格校验未通过：落后 {v['pending']}，多余 {v['deleting']}，"
                   f"为避免数据不一致，切换已停止。", "失败")
        finish(task, "failed", "严格校验未通过，禁止切换")
        return
    tlog(task, "严格校验通过，可以切换。", "完成")

    try:
        step(task, 6, 8, "记录切换前状态")
        save_cutover_state(s, smount, src["device"], dst["device"],
                           dst.get("fstype") or "xfs", sw["dst_mount"])
        tlog(task, f"已记录：源设备 {src['device']}，目标设备 {dst['device']}，"
                   f"状态文件 {_state_path(smount)}", "完成")

        step(task, 7, 8, "切换挂载设备")
        tlog(task, "卸载前再检查一次两个挂载点的占用情况…")
        busy2 = []
        for mp, label in ((smount, "源"), (sw["dst_mount"], "目标")):
            pids = log_busy(task, s, mp, label)
            if pids:
                busy2.append(f"{label} {mp}（PID {'、'.join(pids)}）")
        if busy2:
            raise RuntimeError("挂载点被进程占用，尚未卸载任何目录："
                               + "；".join(busy2))
        tlog(task, f"先卸载原目标挂载点 {sw['dst_mount']}（迁移副本，先卸它不会中断源目录）…")
        r = umount_retry(s, sw["dst_mount"])
        if r["rc"] != 0:
            raise RuntimeError(f"卸载目标挂载点 {sw['dst_mount']} 失败：{r['err']}"
                               f"（源挂载点仍在使用，未受影响）")
        tlog(task, "目标挂载点已卸载。", "完成")
        tlog(task, f"卸载源挂载点 {smount}…")
        r = umount_retry(s, smount)
        if r["rc"] != 0:
            tlog(task, "源挂载点卸载失败，正在把目标挂载点重新挂回…", "警告")
            if ensure_mount(s, dst["device"], sw["dst_mount"]):
                tlog(task, "目标挂载点已恢复。", "完成")
            raise RuntimeError(f"卸载源挂载点 {smount} 失败：{r['err']}")
        tlog(task, "源挂载点已卸载。", "完成")
        tlog(task, f"把目标设备 {dst['device']} 挂到 {smount}…")
        r = s.run(f"mount {q(dst['device'])} {q(smount)}")
        if r["rc"] != 0:
            raise RuntimeError(f"挂载失败：{r['err']}")
        r = s.run(f"findmnt -n -o SOURCE -T {q(smount)}")
        if r["out"].strip() != dst["device"]:
            raise RuntimeError(f"挂载校验失败：{r['out'].strip()} != {dst['device']}")
        tlog(task, f"挂载成功，{smount} 当前使用 {dst['device']}。", "完成")

        step(task, 8, 8, "更新开机挂载配置")
        tlog(task, "更新 /etc/fstab，使重启后仍然使用新设备…")
        fr = fstab_rewrite(job, dst["device"], smount, dst.get("fstype") or "xfs")
        tlog(task, f"fstab 已更新，原文件备份为 {fr['backup']}。", "完成")
        tlog(task, f"切换完成：{dst['device']} 已挂到 {smount}。", "完成")
        finish(task, "done", f"切换完成：{dst['device']} → {smount}")
    except Exception as e:
        tlog(task, f"切换过程中失败：{e}", "失败")
        tlog(task, "正在尝试恢复原来的挂载，避免目录不可用…", "警告")
        cur = s.run(f"findmnt -n -o SOURCE -T {q(smount)} 2>/dev/null")["out"].strip()
        if cur and cur != src["device"]:
            s.run(f"umount {q(smount)} 2>/dev/null")
        ok_src = ensure_mount(s, src["device"], smount)
        ok_dst = ensure_mount(s, dst["device"], sw["dst_mount"])
        tlog(task, f"恢复源挂载点 {smount}：{'成功' if ok_src else '失败'}", 
             "完成" if ok_src else "失败")
        tlog(task, f"恢复目标挂载点 {sw['dst_mount']}：{'成功' if ok_dst else '失败'}",
             "完成" if ok_dst else "失败")
        if ok_src:
            s.run(f"rm -f {q(_state_path(smount))} 2>/dev/null")
            tlog(task, "已清理本次未完成的切换记录。", "信息")
        else:
            tlog(task, "源挂载点未恢复，切换记录已保留，便于人工核对或回滚。", "警告")
        finish(task, "failed", f"{e}（已尝试回滚挂载）")


def do_rollback(task: Dict[str, Any], job: Dict[str, Any], confirm: str) -> None:
    s = require_ssh()
    if confirm != "ROLLBACK":
        tlog(task, "没有收到 ROLLBACK 确认，回滚已取消。", "失败")
        finish(task, "failed", "未确认 ROLLBACK")
        return
    step(task, 1, 7, "读取切换记录")
    src = probe_path(job["src"])
    smount = src.get("mountpoint") or src["path"]
    cur = src.get("device")
    state = read_cutover_state(s, smount)
    if not state:
        tlog(task, "没有找到该挂载点的切换记录，无法判断当前是否已切换。", "失败")
        tlog(task, "请确认当前挂载设备后手动恢复，或先重新执行切换以生成记录。", "提示")
        finish(task, "failed",
               "没有找到该挂载点的切换记录，无法安全判断当前是否已切换；"
               "请确认当前挂载设备后手动恢复，或先重新执行切换以生成记录")
        return
    src_dev = state.get("src_dev")
    dst_dev = state.get("dst_dev")
    dst_mount = state.get("dst_mount") or job.get("dst") or ""
    tlog(task, f"切换记录时间：{state.get('time') or '未知'}")
    tlog(task, f"源设备：{src_dev}")
    tlog(task, f"目标设备：{dst_dev}")
    tlog(task, f"原目标挂载点：{dst_mount or '未记录'}")

    step(task, 2, 7, "核对当前挂载")
    tlog(task, f"当前 {smount} 挂载的是：{cur}")
    if state.get("rolled_back"):
        tlog(task, f"该挂载点已于 {state.get('rolled_back_at') or '之前'} 回滚过，"
                   f"无需重复回滚。", "失败")
        finish(task, "failed",
               f"该挂载点已于 {state.get('rolled_back_at') or '之前'} 回滚过，"
               f"当前挂载 {cur}，无需重复回滚")
        return
    if cur == src_dev:
        state["rolled_back"] = True
        state["rolled_back_at"] = now()
        write_cutover_state(s, state)
        tlog(task, f"当前已经是源设备 {src_dev}，说明已回滚，无需重复操作。", "警告")
        finish(task, "failed", f"当前已是源设备 {src_dev}，无需回滚")
        return
    if cur != dst_dev:
        tlog(task, f"当前设备 {cur} 与切换记录中的目标设备 {dst_dev} 不一致。", "失败")
        tlog(task, "为避免挂错设备，回滚已停止，请人工核对。", "提示")
        finish(task, "failed",
               f"当前挂载设备 {cur} 与切换记录 {dst_dev} 不一致，拒绝回滚")
        return
    tlog(task, "当前挂载的是目标设备，符合回滚条件。", "完成")

    step(task, 3, 7, "检查挂载点是否被进程占用")
    r = s.run(f"fuser -m {q(smount)} 2>/dev/null | wc -w")
    used = int(r["out"].strip() or 0)
    if used > 0:
        rr = s.run(f"fuser -m {q(smount)} 2>/dev/null")
        tlog(task, f"{smount} 仍有 {used} 个进程占用：{rr['out'].strip()}", "失败")
        tlog(task, "请先停止相关业务进程，再重新回滚。", "提示")
        finish(task, "failed", f"{smount} 仍有进程占用")
        return
    tlog(task, "没有进程占用，可以继续。", "完成")

    step(task, 4, 7, "卸载目标设备")
    tlog(task, f"从 {smount} 卸载目标设备 {cur}…")
    r = s.run(f"umount {q(smount)}")
    if r["rc"] != 0:
        tlog(task, f"卸载失败：{r['err']}", "失败")
        finish(task, "failed", f"卸载失败：{r['err']}")
        return
    tlog(task, "卸载成功。", "完成")

    step(task, 5, 7, "挂载源设备")
    tlog(task, f"把源设备 {src_dev} 挂到 {smount}…")
    r = s.run(f"mount {q(src_dev)} {q(smount)}")
    if r["rc"] != 0:
        tlog(task, f"挂载源设备失败：{r['err']}", "失败")
        tlog(task, f"正在把目标设备 {dst_dev} 挂回 {smount}，避免目录不可用…", "警告")
        s.run(f"mount {q(dst_dev)} {q(smount)} 2>/dev/null")
        finish(task, "failed", f"挂载源设备失败：{r['err']}（已尝试恢复目标设备）")
        return
    rr = s.run(f"findmnt -n -o SOURCE -T {q(smount)}")
    if rr["out"].strip() != src_dev:
        tlog(task, f"挂载校验异常：当前显示 {rr['out'].strip()}，期望 {src_dev}。", "警告")
    else:
        tlog(task, f"源设备已挂回，{smount} 当前使用 {src_dev}。", "完成")

    step(task, 6, 7, "恢复开机挂载配置")
    tlog(task, "更新 /etc/fstab，使重启后使用源设备…")
    try:
        fr = fstab_rewrite(job, src_dev, smount,
                           state.get("fstype") or src.get("fstype") or "xfs")
        tlog(task, f"fstab 已更新，原文件备份为 {fr['backup']}。", "完成")
    except Exception as e:
        tlog(task, f"更新 fstab 失败：{e}", "失败")
        finish(task, "failed", f"源设备已挂回 {smount}，但更新 fstab 失败：{e}")
        return

    step(task, 7, 7, "恢复目标设备挂载并记录回滚")
    extra = ""
    if dst_mount and dst_mount.rstrip("/") != smount.rstrip("/"):
        tlog(task, f"把目标设备 {dst_dev} 挂回 {dst_mount}…")
        s.run(f"mkdir -p {q(dst_mount)}")
        rr = s.run(f"mount {q(dst_dev)} {q(dst_mount)}")
        if rr["rc"] == 0:
            tlog(task, f"目标设备已挂回 {dst_mount}。", "完成")
            extra = f"；目标设备已挂回 {dst_mount}"
        else:
            tlog(task, f"目标设备挂回 {dst_mount} 失败：{rr['err']}", "警告")
            extra = f"；目标设备挂回 {dst_mount} 失败：{rr['err']}"
    state["rolled_back"] = True
    state["rolled_back_at"] = now()
    write_cutover_state(s, state)
    tlog(task, f"已在状态文件中记录回滚时间：{state['rolled_back_at']}", "完成")
    tlog(task, f"回滚完成：{src_dev} 已挂回 {smount}。", "完成")
    finish(task, "done", f"回滚完成：{src_dev} → {smount}{extra}")


# ------------------------------------------------------------------ API
@app.middleware("http")
async def token_guard(request: Request, call_next):
    if request.url.path.startswith("/api/") and request.url.path != "/api/bootstrap":
        tok = request.headers.get("x-token") or request.query_params.get("token")
        if tok != TOKEN:
            return JSONResponse({"detail": "invalid token"}, status_code=403)
    if request.client and request.client.host not in ("127.0.0.1", "::1"):
        return JSONResponse({"detail": "local only"}, status_code=403)
    return await call_next(request)


@app.get("/api/bootstrap")
def bootstrap():
    return {"token": TOKEN}


@app.post("/api/connect")
def connect(body: Dict[str, Any]):
    global SSH, SSH_DETAIL
    host = body.get("host", "").strip()
    user = body.get("user", "").strip()
    mode = body.get("login_mode", "root")
    become = mode in ("su", "user", "nonroot")
    root_password = body.get("root_password", "")
    if not host or not user:
        raise HTTPException(400, "主机与用户名必填")
    if become and not root_password:
        raise HTTPException(400, "非 root 登录需要填写 root 密码")
    app_log(f"请求连接：{user}@{host}:{body.get('port', 22)}")
    with STATE_LOCK:
        if any(t["status"] == "running" for t in TASKS.values()):
            raise HTTPException(409, "有任务正在执行，请等待完成或先取消再重新连接")
    if SSH is not None:
        SSH.close()
        SSH = None
    CUTOVER_CACHE.clear()
    try:
        SSH = Session(host, body.get("port", 22), user,
                      body.get("password", ""), body.get("key_path", ""),
                      body.get("passphrase", ""), body.get("trust_new", True),
                      become_root=become, root_password=root_password)
        chk = SSH.run("id -u")
        if chk["out"].strip() != "0":
            SSH.close(); SSH = None
            if become:
                raise RuntimeError("非 root 登录成功，但无法切换到 root：请检查 root 密码或 wheel 权限")
            raise RuntimeError("管理员登录需要 root 用户；非 root 用户请选择第二种登录方式")
        info = {}
        for key, cmd in {
            "hostname": "hostname", "os": "grep PRETTY_NAME /etc/os-release | cut -d= -f2- | tr -d '\"'",
            "rsync": "rsync --version | head -1", "user": "id -un",
        }.items():
            r = SSH.run(cmd)
            info[key] = (r["out"] or r["err"]).strip().splitlines()[0] if (r["out"] or r["err"]).strip() else ""
        SSH_DETAIL.clear()
        SSH_DETAIL.update({"host": host, "port": int(body.get("port", 22)),
                           "user": user, "login_user": user,
                           "login_mode": "su" if become else "root",
                           "become_root": become,
                           "fingerprint": SSH.fingerprint, "info": info})
        app_log(f"连接成功：{user}@{host}:{body.get('port', 22)}"
                f"{'（su root）' if become else '（root）'} / "
                f"{info.get('hostname')} / {info.get('os')}")
        return {"ok": True, "fingerprint": SSH.fingerprint, "info": info}
    except paramiko.BadHostKeyException:
        SSH = None
        SSH_DETAIL.clear()
        app_log(f"连接失败：{user}@{host} 主机指纹不一致", "失败")
        raise HTTPException(409, "主机指纹与记录不一致，已拒绝连接；请确认主机未被替换")
    except paramiko.AuthenticationException:
        SSH = None
        SSH_DETAIL.clear()
        app_log(f"连接失败：{user}@{host} 认证失败", "失败")
        raise HTTPException(401, "认证失败：用户名或密码/私钥不正确")
    except Exception as e:
        SSH = None
        SSH_DETAIL.clear()
        app_log(f"连接失败：{user}@{host} / {e}", "失败")
        raise HTTPException(502, f"连接失败：{e}")


@app.post("/api/disconnect")
def disconnect():
    global SSH, SSH_DETAIL
    if SSH:
        SSH.close()
        SSH = None
    SSH_DETAIL.clear()
    CUTOVER_CACHE.clear()
    app_log("已断开 SSH 连接")
    return {"ok": True}


@app.get("/api/state")
def state():
    with STATE_LOCK:
        running = [{k: v for k, v in t.items() if k != "cancel"}
                   for t in TASKS.values() if t["status"] == "running"]
    return {
        "connected": SSH is not None,
        "host": SSH.host if SSH else None,
        "session": SSH_DETAIL,
        "jobs": JOBS,
        "tasks": running,
        "queue": [{"id": x["id"], "job": x["job_id"], "job_name": x.get("job_name"),
                   "action": x["action"]} for x in QUEUE],
        "recovered": RECOVERED[-5:],
        "history": HIST[-20:],
        "histories": {j["id"]: job_history(j) for j in JOBS},
    }


@app.post("/api/probe")
def probe(body: Dict[str, Any]):
    p = body.get("path", "").strip()
    if not p.startswith("/"):
        raise HTTPException(400, "必须是绝对路径")
    res = probe_path(p)
    res["switchable"] = None
    return res


@app.post("/api/jobs")
def add_job(body: Dict[str, Any]):
    name = (body.get("name") or "").strip()
    src = (body.get("src") or "").strip()
    dst = (body.get("dst") or "").strip()
    if not src.startswith("/") or not dst.startswith("/"):
        raise HTTPException(400, "源/目标必须是绝对路径")
    try:
        validate_pair(src, dst)
    except ValueError as e:
        raise HTTPException(400, str(e))
    if not name:
        name = src.rstrip("/").split("/")[-1] or "job"
    job = {"id": uuid.uuid4().hex[:8], "name": name, "src": src, "dst": dst,
           "note": body.get("note", "")}
    JOBS.append(job)
    save_profiles()
    app_log(f"新增任务对：{job['name']} / {job['src']} -> {job['dst']}")
    return {"ok": True, "job": job}


@app.get("/api/jobs/{job_id}/cutover")
def get_cutover(job_id: str):
    job = next((j for j in JOBS if j["id"] == job_id), None)
    if not job:
        raise HTTPException(404, "任务不存在")
    return {"job_id": job_id, "cutover": job_cutover(job, True)}


@app.get("/api/jobs/{job_id}/counts")
def job_counts(job_id: str):
    job = next((j for j in JOBS if j["id"] == job_id), None)
    if not job:
        raise HTTPException(404, "任务不存在")
    require_ssh()
    cap = capacity_check(job)
    cap["dst_avail"] = cap.pop("avail")
    return cap


@app.delete("/api/jobs/{job_id}")
def del_job(job_id: str):
    global JOBS
    if any(t.get("status") == "running" and t.get("job") == job_id
           for t in TASKS.values()):
        raise HTTPException(409, "该任务对正在运行，任务结束后才能删除")
    JOBS = [j for j in JOBS if j["id"] != job_id]
    save_profiles()
    app_log(f"删除任务对：{job_id}")
    return {"ok": True}


@app.post("/api/actions")
def action(body: Dict[str, Any]):
    job_id = body.get("job_id")
    act = body.get("action")
    job = next((j for j in JOBS if j["id"] == job_id), None)
    if not job:
        raise HTTPException(404, "任务不存在")
    require_ssh()
    app_log(f"请求操作：{job['name']} / {ACTION_NAMES.get(act, act)}")
    if act in ("full", "incr", "incr_delete", "verify",
               "cutover_preview", "cutover") and job_cutover(job, True):
        app_log(f"拒绝操作：{job['name']} 已切换，只有回滚可用", "警告")
        raise HTTPException(409, "该任务对已切换，请先回滚")
    if body.get("queue") and act in ("full", "incr", "incr_delete"):
        with QUEUE_LOCK:
            QUEUE.append({"id": uuid.uuid4().hex[:8], "job_id": job_id,
                          "job_name": job["name"], "action": act,
                          "checksum": bool(body.get("checksum"))})
            pos = len(QUEUE)
        app_log(f"已加入队列：{job['name']} / {ACTION_NAMES.get(act, act)} / 第 {pos} 位")
        return {"queued": True, "position": pos}
    if act not in ("check", "full", "incr", "incr_delete", "verify",
                   "cutover_preview", "cutover", "rollback"):
        raise HTTPException(400, "未知动作")
    try:
        validate_pair(job["src"], job["dst"])
    except ValueError as e:
        raise HTTPException(400, str(e))
    with STATE_LOCK:
        if any(t["status"] == "running" and t["action"] not in ("check", "verify")
               for t in TASKS.values()):
            raise HTTPException(409, "已有写任务在执行")
        task = new_task(job, act)
    app_log(f"开始任务：{job['name']} / {ACTION_NAMES.get(act, act)} / {task['id']}")
    if act in ("cutover", "rollback"):
        target = (lambda: do_cutover(task, job, body.get("confirm", ""),
                                     body.get("confirm_delete", ""))) if act == "cutover" \
            else (lambda: do_rollback(task, job, body.get("confirm", "")))
        th = threading.Thread(target=_guard(target, task), daemon=True)
    elif act == "cutover_preview":
        th = threading.Thread(target=_guard(lambda: preview_thread(task, job), task),
                              daemon=True)
    else:
        th = threading.Thread(target=task_thread, args=(task, job, act, body), daemon=True)
    th.start()
    return {"ok": True, "task_id": task["id"]}


def _guard(fn, task):
    def inner():
        try:
            fn()
        except Exception as e:
            log_line(task, f"[{now()}] 异常：{e}")
            finish(task, "failed", str(e))
    return inner


@app.delete("/api/queue/{qid}")
def cancel_queue(qid: str):
    with QUEUE_LOCK:
        for i, x in enumerate(QUEUE):
            if x["id"] == qid:
                QUEUE.pop(i)
                return {"ok": True}
    raise HTTPException(404, "队列项不存在")


@app.post("/api/tasks/{task_id}/cancel")
def cancel(task_id: str):
    t = TASKS.get(task_id)
    if not t:
        raise HTTPException(404, "任务不存在")
    t["cancel"].set()
    tlog(t, "收到取消请求，正在停止远端任务…", "警告")
    app_log(f"请求取消：{t.get('job_name')} / {t.get('action')} / {task_id}", "警告")
    return {"ok": True}


@app.get("/api/tasks/{task_id}/log")
def task_log(task_id: str):
    t = TASKS.get(task_id)
    if not t or not Path(t["log"]).exists():
        raise HTTPException(404, "日志不存在")
    return FileResponse(t["log"], media_type="text/plain; charset=utf-8",
                        filename=Path(t["log"]).name)


def monitor_recovered(ent: Dict[str, Any]) -> None:
    try:
        s = require_ssh()
    except Exception:
        ent["monitoring"] = False
        return
    pidfile = ent.get("pidfile") or ""
    while ent.get("monitoring"):
        time.sleep(10)
        try:
            r = s.run(f"p=$(cat {q(pidfile)} 2>/dev/null); "
                      f"[ -n \"$p\" ] && [ -d /proc/$p ] && echo alive || echo dead",
                      timeout=30)
        except Exception:
            continue
        if "alive" not in r["out"]:
            break
    ent["monitoring"] = False
    ent["status"] = "finished"
    ent["finished"] = now()
    job = next((j for j in JOBS if j["id"] == ent.get("job")), None)
    msg = "远端任务已结束"
    if job:
        try:
            v = verify_job(job)
            msg = f"远端任务已结束；校验落后 {v['pending']}，多余 {v['deleting']}"
        except Exception as e:
            msg = f"远端任务已结束；校验失败：{e}"
    append_history({"time": ent.get("started"), "job": ent.get("job_name"),
                    "job_id": ent.get("job"),
                    "action": ent.get("action"), "status": "done",
                    "elapsed": 0, "message": msg})
    BUS.publish({"type": "recovered", "id": ent.get("id"),
                 "status": "finished", "message": msg})


@app.post("/api/recovered/{tid}")
def recovered_action(tid: str, body: Dict[str, Any]):
    s = require_ssh()
    ent = next((r for r in RECOVERED if r.get("id") == tid), None)
    if not ent:
        raise HTTPException(404, "记录不存在")
    op = body.get("op")
    pidfile = ent.get("pidfile") or ""

    def alive() -> bool:
        if not pidfile:
            return False
        r = s.run(f"p=$(cat {q(pidfile)} 2>/dev/null); "
                  f"[ -n \"$p\" ] && [ -d /proc/$p ] && echo alive || echo dead",
                  timeout=30)
        return "alive" in r["out"]

    if op == "probe":
        a = alive()
        ent["alive"] = a
        app_log(f"接管检查：{ent.get('job_name')} / {ent.get('action')} / "
                f"{'仍在运行' if a else '已结束'}")
        return {"alive": a}
    if op == "kill":
        if alive():
            s.run(f"p=$(cat {q(pidfile)} 2>/dev/null); kill -TERM -- -$p 2>/dev/null; "
                  f"rm -f {q(pidfile)}", timeout=30)
        ent["status"] = "killed"
        ent["alive"] = False
        append_history({"time": ent.get("started"), "job": ent.get("job_name"),
                        "job_id": ent.get("job"),
                        "action": ent.get("action"), "status": "cancelled",
                        "elapsed": 0, "message": "人工终止残留任务"})
        app_log(f"接管终止：{ent.get('job_name')} / {ent.get('action')}", "警告")
        BUS.publish({"type": "recovered", "id": tid, "status": "killed",
                     "message": "已终止远端进程"})
        return {"ok": True}
    if op == "monitor":
        if ent.get("monitoring"):
            return {"ok": True, "monitoring": True}
        app_log(f"接管监控：{ent.get('job_name')} / {ent.get('action')}")
        ent["monitoring"] = True
        threading.Thread(target=monitor_recovered, args=(ent,), daemon=True).start()
        return {"ok": True, "monitoring": True}
    raise HTTPException(400, "未知操作")


@app.get("/api/events")
async def events():
    qq = BUS.subscribe()

    async def gen():
        try:
            yield "retry: 3000\n\n"
            while True:
                try:
                    item = qq.get_nowait()
                    yield f"data: {item}\n\n"
                except queue.Empty:
                    await asyncio.sleep(0.2)
                    yield ": ping\n\n"
        finally:
            BUS.unsubscribe(qq)

    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache"})


app.mount("/static", StaticFiles(directory=str(APP_DIR / "static")), name="static")


@app.get("/")
def index():
    return FileResponse(APP_DIR / "static" / "index.html")


_THREADS_STARTED = False


def start_background() -> None:
    global _THREADS_STARTED
    if _THREADS_STARTED:
        return
    _THREADS_STARTED = True
    app_log(f"迁移控制台启动：监听 127.0.0.1，任务对 {len(JOBS)} 个")
    threading.Thread(target=stall_watch, daemon=True).start()
    threading.Thread(target=queue_worker, daemon=True).start()


start_background()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="127.0.0.1",
                port=int(os.environ.get("PORT", "8766")),
                log_level="info", ws="none")
