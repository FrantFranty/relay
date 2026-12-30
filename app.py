#!/usr/bin/env python3
"""Relay — универсальная панель сервисов сервера (один stdlib-процесс).

Список сервисов — services.json рядом со скриптом (или RELAY_CONFIG),
подхватывается без перезапуска. Служебные ключи начинаются с "_":
_title — заголовок панели, _cleanup — правила чистки логов,
_quick — быстрые процессы (одноразовые команды из панели).
_quick: [{"name": "...", "command": "...", "desc": "..."}], правки через UI
или файлом. Окружение: RELAY_HOST (127.0.0.1), RELAY_PORT (8090),
RELAY_REDIRECT_PORT (80; 0 — выключить), RELAY_TITLE, RELAY_CONFIG.
"""
import base64
import fcntl
import gzip
import hashlib
import html
import json
import os
import pty
import pwd
import re
import shutil
import signal
import socket
import struct
import subprocess
import termios
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit
from urllib.request import urlopen

HOST = os.environ.get("RELAY_HOST", "127.0.0.1")
PORT = int(os.environ.get("RELAY_PORT", "8090"))
REDIRECT_PORT = int(os.environ.get("RELAY_REDIRECT_PORT", "80") or 0)
DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_FILE = os.environ.get("RELAY_CONFIG") or os.path.join(DIR, "services.json")
ACTIONS = ("start", "stop", "restart")


# ---------------------------------------------------------------- config

def load_config():
    try:
        with open(CONFIG_FILE, encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            return data
    except Exception:
        pass
    return {}


def load_services(config=None):
    config = load_config() if config is None else config
    return {k: v for k, v in config.items() if not k.startswith("_") and isinstance(v, dict)}


def panel_title():
    return os.environ.get("RELAY_TITLE") or str(load_config().get("_title") or "Relay")


def service_cmd(sid, svc, action):
    cmd = svc.get(action)
    if cmd:
        return cmd if isinstance(cmd, list) else ["sh", "-c", str(cmd)]
    return [sid, action]


QUICK_MAX = 50


def load_quick(config=None):
    config = load_config() if config is None else config
    items = config.get("_quick")
    if not isinstance(items, list):
        return []
    return [{"name": str(q.get("name", "")), "command": str(q.get("command", "")),
             "desc": str(q.get("desc", ""))} for q in items
            if isinstance(q, dict) and q.get("name") and q.get("command")]


def save_quick(items):
    cfg = load_config()
    if items:
        cfg["_quick"] = items
    else:
        cfg.pop("_quick", None)
    tmp = CONFIG_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)
        f.write("\n")
    os.replace(tmp, CONFIG_FILE)
    _STATUS[1] = None


def quick_action(data):
    items = load_quick()
    action = data.get("action")
    if action == "add":
        name = str(data.get("name") or "").strip()
        cmd = str(data.get("command") or "").strip()
        desc = str(data.get("desc") or "").strip()
        if not name or not cmd:
            return 400, {"ok": False, "error": "нужны название и команда"}
        if len(name) > 80 or len(cmd) > 1000 or len(desc) > 200:
            return 400, {"ok": False, "error": "слишком длинно"}
        if len(items) >= QUICK_MAX:
            return 400, {"ok": False, "error": f"лимит {QUICK_MAX} процессов"}
        items.append({"name": name, "command": cmd, **({"desc": desc} if desc else {})})
        try:
            save_quick(items)
        except OSError as e:
            return 500, {"ok": False, "error": f"не удалось записать конфиг: {e}"}
        return 200, {"ok": True, "index": len(items) - 1}
    if action in ("delete", "del"):
        try:
            del items[int(data.get("index"))]
        except Exception:
            return 400, {"ok": False, "error": "unknown quick process"}
        try:
            save_quick(items)
        except OSError as e:
            return 500, {"ok": False, "error": f"не удалось записать конфиг: {e}"}
        return 200, {"ok": True}
    return 400, {"ok": False, "error": "unknown action"}


CONFIG_MAX_BYTES = 262144


def validate_config_text(text):
    if len(text.encode("utf-8")) > CONFIG_MAX_BYTES:
        return None, "конфиг слишком большой"
    try:
        cfg = json.loads(text)
    except Exception as e:
        return None, f"невалидный JSON: {e}"
    if not isinstance(cfg, dict):
        return None, "верхний уровень конфига должен быть объектом"
    for k, v in cfg.items():
        if k.startswith("_"):
            if k == "_title":
                if not isinstance(v, str):
                    return None, "_title должен быть строкой"
            elif k == "_cleanup":
                if not isinstance(v, list) or not all(isinstance(x, dict) for x in v):
                    return None, "_cleanup должен быть списком объектов"
            elif k == "_quick":
                if not isinstance(v, list):
                    return None, "_quick должен быть списком"
                for q in v:
                    if not isinstance(q, dict) or not isinstance(q.get("name"), str) or not isinstance(q.get("command"), str) or not q["name"].strip() or not q["command"].strip():
                        return None, "у каждого _quick нужны непустые name и command"
            else:
                return None, f"неизвестный служебный ключ: {k}"
        elif not isinstance(v, dict):
            return None, f"сервис {k}: значение должно быть объектом"
    return cfg, None


def read_config_text():
    try:
        with open(CONFIG_FILE, encoding="utf-8") as f:
            return f.read(), None
    except FileNotFoundError:
        return "", None
    except OSError as e:
        return None, str(e)


def save_config_text(text):
    cfg, err = validate_config_text(text)
    if err:
        return 400, {"ok": False, "error": err}
    if not text.endswith("\n"):
        text += "\n"
    try:
        if os.path.exists(CONFIG_FILE):
            shutil.copy2(CONFIG_FILE, CONFIG_FILE + ".bak")
        tmp = CONFIG_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(text)
        os.replace(tmp, CONFIG_FILE)
    except OSError as e:
        return 500, {"ok": False, "error": f"не удалось записать конфиг: {e}"}
    _STATUS[1] = None
    return 200, {"ok": True}


TERM_MAX = 6
_TERM_SESSIONS = {}
_TERM_LOCK = threading.Lock()


def _relay_static(name):
    try:
        with open(os.path.join(DIR, "relay_static", name), "rb") as f:
            return f.read()
    except OSError:
        return b""


# ---------------------------------------------------------------- terminal (PTY + WebSocket)

def _term_resize(fd, rows, cols):
    try:
        fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", max(2, rows), max(2, cols), 0, 0))
    except Exception:
        pass


def _term_shell():
    for cand in (os.environ.get("RELAY_SHELL"), os.environ.get("SHELL"),
                 pwd.getpwuid(os.getuid()).pw_shell if hasattr(os, "getuid") else None):
        if cand and os.path.isfile(cand) and os.access(cand, os.X_OK):
            return cand
    return shutil.which("bash") or "/bin/sh"


def _term_cwd():
    for cand in (os.environ.get("RELAY_CWD"), os.path.expanduser("~")):
        if cand and os.path.isdir(cand):
            return cand
    return "/"


def _term_spawn(cols, rows):
    master_fd, slave_fd = pty.openpty()
    _term_resize(master_fd, rows, cols)
    env = {**os.environ, "TERM": "xterm-256color", "COLORTERM": "truecolor",
           "LANG": os.environ.get("LANG", "C.UTF-8"), "SHELL": _term_shell()}
    try:
        p = subprocess.Popen([env["SHELL"], "-i"], stdin=slave_fd, stdout=slave_fd, stderr=slave_fd,
                             cwd=_term_cwd(), env=env, start_new_session=True, close_fds=True)
    except Exception:
        os.close(master_fd)
        os.close(slave_fd)
        raise
    os.close(slave_fd)
    with _TERM_LOCK:
        _TERM_SESSIONS[p.pid] = {"fd": master_fd, "proc": p, "cols": cols, "rows": rows, "t": time.time()}
    _term_cleanup()
    return p.pid, master_fd


def _term_kill(pid):
    try:
        os.killpg(pid, signal.SIGTERM)
    except Exception:
        pass


def _term_close(pid):
    with _TERM_LOCK:
        sess = _TERM_SESSIONS.pop(pid, None)
    if not sess:
        return
    _term_kill(pid)
    proc, th = sess.get("proc"), sess.get("thread")
    if th and th is not threading.current_thread():
        th.join(timeout=1.5)  # reader сам закроет fd, когда pty вернёт EOF
    if proc is not None:
        try:
            proc.wait(timeout=0.5)
        except Exception:
            try:
                os.killpg(pid, signal.SIGKILL)
            except Exception:
                pass
            try:
                proc.wait(timeout=1)
            except Exception:
                pass
    try:
        os.close(sess["fd"])
    except Exception:
        pass


def _term_cleanup():
    with _TERM_LOCK:
        items = list(_TERM_SESSIONS.items())
    for pid, s in items:
        proc = s.get("proc")
        if (proc is not None and proc.poll() is not None) or not alive(pid):
            _term_close(pid)
    with _TERM_LOCK:
        live = sorted(_TERM_SESSIONS.items(), key=lambda kv: kv[1]["t"])
    while len(live) > TERM_MAX:
        _term_close(live.pop(0)[0])


class _WS:
    def __init__(self, rfile, sock):
        self.rfile = rfile
        self.sock = sock
        self.lock = threading.Lock()

    def send(self, payload, opcode=1):
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        n = len(payload)
        if n < 126:
            head = bytes([0x80 | opcode, n])
        elif n < 65536:
            head = bytes([0x80 | opcode, 126]) + struct.pack("!H", n)
        else:
            head = bytes([0x80 | opcode, 127]) + struct.pack("!Q", n)
        with self.lock:
            self.sock.sendall(head + payload)

    def recv(self):
        h = self.rfile.read(2)
        if not h or len(h) < 2:
            return None, None
        b1, b2 = h[0], h[1]
        opcode = b1 & 0x0F
        n = b2 & 0x7F
        if n == 126:
            n = struct.unpack("!H", self.rfile.read(2))[0]
        elif n == 127:
            n = struct.unpack("!Q", self.rfile.read(8))[0]
        if n > 1048576:
            return None, None
        mask = self.rfile.read(4) if b2 & 0x80 else None
        data = self.rfile.read(n) if n else b""
        if mask and data:
            data = bytes(c ^ mask[i & 3] for i, c in enumerate(data))
        return opcode, data

    def close(self):
        try:
            self.send(b"", 8)
        except Exception:
            pass


WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def ws_terminal(self, qs):
    key = (self.headers.get("Sec-WebSocket-Key") or "").strip()
    if not key or (self.headers.get("Upgrade") or "").lower() != "websocket":
        self._send(400, json.dumps({"error": "bad websocket handshake"}))
        return
    try:
        cols = max(20, min(500, int((qs.get("cols") or ["80"])[0] or 80)))
        rows = max(5, min(200, int((qs.get("rows") or ["24"])[0] or 24)))
    except ValueError:
        cols, rows = 80, 24
    try:
        pid, fd = _term_spawn(cols, rows)
    except Exception as e:
        self._send(500, json.dumps({"error": f"pty: {e}"}))
        return
    accept = base64.b64encode(hashlib.sha1((key + WS_GUID).encode()).digest()).decode()
    self.send_response(101, "Switching Protocols")
    self.send_header("Upgrade", "websocket")
    self.send_header("Connection", "Upgrade")
    self.send_header("Sec-WebSocket-Accept", accept)
    self.end_headers()
    ws = _WS(self.rfile, self.connection)
    self.close_connection = True

    def reader():
        try:
            while True:
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                ws.send(chunk, 2)  # сырые байты: xterm сам собирает UTF-8
        except Exception:
            pass
        finally:
            _term_close(pid)
            try:
                ws.send(b"", 8)
            except Exception:
                pass
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass

    t = threading.Thread(target=reader, daemon=True)
    with _TERM_LOCK:
        if pid in _TERM_SESSIONS:
            _TERM_SESSIONS[pid]["thread"] = t
    t.start()
    try:
        while True:
            op, data = ws.recv()
            if op is None:
                break
            if op == 8:
                ws.send(b"", 8)
                break
            if op == 9:
                ws.send(data, 10)
                continue
            if op not in (1, 2) or not data:
                continue
            try:
                msg = json.loads(data.decode("utf-8", "replace"))
            except Exception:
                continue
            t_ = msg.get("t")
            if t_ == "i":
                try:
                    os.write(fd, str(msg.get("d", "")).encode("utf-8"))
                except Exception:
                    break
            elif t_ == "r":
                try:
                    _term_resize(fd, int(msg.get("r", 24)), int(msg.get("c", 80)))
                except Exception:
                    pass
            elif t_ == "close":
                break
    except Exception:
        pass
    _term_close(pid)
    t.join(timeout=1)


# ---------------------------------------------------------------- processes

def run(cmd, timeout=150, cwd=None, env=None):
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, cwd=cwd, env=env)
        return p.returncode, (p.stdout or "").strip(), (p.stderr or "").strip()
    except subprocess.TimeoutExpired:
        return 124, "", "timeout"
    except FileNotFoundError:
        return 127, "", "command not found"


def pgrep(pattern):
    try:
        p = subprocess.run(["pgrep", "-f", pattern], capture_output=True, text=True, timeout=5)
        return [int(x) for x in p.stdout.split() if x.isdigit()]
    except Exception:
        return []


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except Exception:
        return False


def _sysconf(name, default):
    try:
        return os.sysconf(name)
    except Exception:
        return default


CLOCK_TICKS = _sysconf("SC_CLK_TCK", 100)
PAGE_SIZE = _sysconf("SC_PAGE_SIZE", 4096)


def proc_snapshot():
    """Снимок /proc на Linux: (uptime, {pid: cmdline}) — без pgrep/ps."""
    if not os.path.isdir("/proc"):
        return None
    try:
        with open("/proc/uptime") as f:
            uptime = float(f.read().split()[0])
        names = os.listdir("/proc")
    except Exception:
        return None
    procs = {}
    for name in names:
        if not name.isdigit():
            continue
        try:
            with open(f"/proc/{name}/cmdline", "rb") as f:
                cmd = f.read().replace(b"\0", b" ").decode("utf-8", "ignore").strip()
        except OSError:
            continue
        if cmd:
            procs[int(name)] = cmd
    return uptime, procs


def proc_stat(pid, uptime):
    try:
        with open(f"/proc/{pid}/stat", "rb") as f:
            rest = f.read().decode("utf-8", "ignore").rsplit(")", 1)[1].split()
        if rest[0] == "Z":
            return None
        ticks = int(rest[11]) + int(rest[12])
        elapsed = max(uptime - int(rest[19]) / CLOCK_TICKS, 0.01)
        return {
            "rss_mb": int(rest[21]) * PAGE_SIZE / 1048576,
            "cpu_pct": ticks / CLOCK_TICKS / elapsed * 100 if ticks else 0.0,
            "etime_s": elapsed,
        }
    except Exception:
        return None


def fmt_etime(sec):
    sec = int(sec)
    d, sec = divmod(sec, 86400)
    h, sec = divmod(sec, 3600)
    m, s = divmod(sec, 60)
    return (f"{d}-" if d else "") + f"{h:02d}:{m:02d}:{s:02d}"


def find_pids(svc, procs=None):
    pids = []
    if procs is not None:
        for pat in svc.get("pid_patterns") or []:
            try:
                rx = re.compile(pat)
            except re.error:
                continue
            for pid, cmd in procs.items():
                if pid not in pids and rx.search(cmd):
                    pids.append(pid)
    else:
        for pat in svc.get("pid_patterns") or []:
            for pid in pgrep(pat):
                if pid not in pids and alive(pid):
                    pids.append(pid)
    if not pids and svc.get("pid_file"):
        try:
            pid = int(open(svc["pid_file"]).read().strip())
            if alive(pid) and (procs is None or pid in procs):
                pids.append(pid)
        except Exception:
            pass
    return pids


def listeners():
    """{pid: [TCP-порты LISTEN]} — один вызов ss на весь снимок статуса."""
    out = {}
    try:
        p = subprocess.run(["ss", "-tlnp"], capture_output=True, text=True, timeout=5)
        for line in p.stdout.splitlines():
            if "LISTEN" not in line:
                continue
            parts = line.split()
            if len(parts) < 4:
                continue
            try:
                port = int(parts[3].rsplit(":", 1)[1])
            except Exception:
                continue
            for m in re.finditer(r"pid=(\d+)", line):
                out.setdefault(int(m.group(1)), []).append(port)
    except Exception:
        pass
    return out


def listeners_for(pids):
    """{pid: [TCP-порты LISTEN]} через /proc/net/tcp* и /proc/<pid>/fd — без ss."""
    if not pids:
        return {}
    port_by_inode = {}
    for name in ("/proc/net/tcp", "/proc/net/tcp6"):
        try:
            with open(name) as f:
                next(f, None)
                for line in f:
                    p = line.split()
                    if len(p) > 9 and p[3] == "0A":
                        port_by_inode[p[9]] = int(p[1].rsplit(":", 1)[1], 16)
        except Exception:
            continue
    out = {}
    for pid in pids:
        ports = []
        try:
            fds = os.listdir(f"/proc/{pid}/fd")
        except OSError:
            continue
        for fd in fds:
            try:
                link = os.readlink(f"/proc/{pid}/fd/{fd}")
            except OSError:
                continue
            if link.startswith("socket:["):
                port = port_by_inode.get(link[8:-1])
                if port is not None and port not in ports:
                    ports.append(port)
        if ports:
            out[pid] = ports
    return out


def group_info(pids, procs=None, uptime=0.0):
    """Сводка по процессам группы: из снимка /proc или запасным ps."""
    if not pids:
        return None
    if procs is not None:
        rows = []
        for pid in pids:
            info = proc_stat(pid, uptime)
            if info:
                rows.append({"pid": pid, **info})
        if not rows:
            return None
        main = max(rows, key=lambda r: r["rss_mb"])
        return {
            "pid": main["pid"],
            "rss_mb": round(sum(r["rss_mb"] for r in rows), 1),
            "cpu_pct": round(sum(r["cpu_pct"] for r in rows), 1),
            "etime": fmt_etime(main["etime_s"]),
        }
    try:
        p = subprocess.run(
            ["ps", "-o", "pid=,rss=,pcpu=,etime=", "-p", ",".join(map(str, pids))],
            capture_output=True, text=True, timeout=5,
        )
    except Exception:
        return None
    rows = []
    for line in p.stdout.splitlines():
        parts = line.split()
        if len(parts) >= 4 and parts[0].isdigit():
            try:
                rows.append({"pid": int(parts[0]), "rss_mb": int(parts[1]) / 1024,
                             "cpu_pct": float(parts[2]), "etime": parts[3]})
            except ValueError:
                pass
    if not rows:
        return None
    main = max(rows, key=lambda r: r["rss_mb"])
    return {
        "pid": main["pid"],
        "rss_mb": round(sum(r["rss_mb"] for r in rows), 1),
        "cpu_pct": round(sum(r["cpu_pct"] for r in rows), 1),
        "etime": main["etime"],
    }


HEALTH_TTL = 3.0
_HEALTH = {}
_HEALTH_PENDING = set()
_HEALTH_LOCK = threading.Lock()


def _health_refresh(urls):
    results = {}
    for url in urls:
        try:
            with urlopen(url, timeout=2) as r:
                body = r.read(300).decode("utf-8", "ignore")
                results[url] = {"ok": True, "detail": " ".join(body.split())[:120]}
        except Exception:
            results[url] = {"ok": False, "detail": "no response"}
    now = time.time()
    with _HEALTH_LOCK:
        for url, res in results.items():
            _HEALTH[url] = {**res, "t": now}
        _HEALTH_PENDING.difference_update(results)


def health_check(urls):
    if not urls:
        return None  # нет HTTP-проверки — здоровье определяем по процессу
    now = time.time()
    with _HEALTH_LOCK:
        cached = [_HEALTH.get(u) for u in urls]
        todo = [u for u, c in zip(urls, cached)
                if (c is None or now - c["t"] >= HEALTH_TTL) and u not in _HEALTH_PENDING]
        if todo:
            _HEALTH_PENDING.update(todo)
            threading.Thread(target=_health_refresh, args=(todo,), daemon=True).start()
    for c in cached:
        if c and c["ok"]:
            return {"ok": True, "detail": c["detail"]}
    known = next((c for c in cached if c), None)
    if known:
        return {"ok": False, "detail": known["detail"]}
    return {"ok": True, "detail": "checking"}


# ---------------------------------------------------------------- state

def service_state(sid, svc, port_map=None, procs=None, pids=None, uptime=0.0):
    if pids is None:
        pids = find_pids(svc, procs)
    running = bool(pids)
    info = group_info(pids, procs, uptime) if running else None
    port_map = port_map or {}
    listen = list(dict.fromkeys(p for pid in pids for p in port_map.get(pid, []))) if running else []
    urls = svc.get("health_urls") or []
    if any("{port}" in u for u in urls):
        urls = [u.replace("{port}", str(p)) for u in urls for p in listen]
    health = health_check(urls) if running else {"ok": False, "detail": "stopped"}
    if health is None:
        health = {"ok": running, "detail": "process" if running else "stopped"}
    port = svc.get("port") or (listen[0] if listen else None)
    dash_url = svc.get("dash_url", "")
    if "{port}" in dash_url and port:
        dash_url = dash_url.replace("{port}", str(port))
    elif "{port}" in dash_url:
        dash_url = ""
    return {
        "id": sid,
        "name": svc.get("name", sid),
        "desc": svc.get("desc", ""),
        "port": port,
        "dash_url": dash_url,
        "has_log": bool(svc.get("log_file")),
        "running": running and health["ok"],
        "process_alive": running,
        "pid": info["pid"] if info else None,
        "rss_mb": round(info["rss_mb"], 1) if info else None,
        "cpu_pct": info["cpu_pct"] if info else None,
        "etime": info["etime"] if info else None,
        "health": health,
    }


def self_memory_mb():
    try:
        with open("/proc/self/statm") as f:
            return round(int(f.read().split()[1]) * PAGE_SIZE / 1048576, 1)
    except Exception:
        try:
            import resource
            rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            return round(rss / (1048576 if os.uname().sysname == "Darwin" else 1024), 1)
        except Exception:
            return None


def system_metrics():
    try:
        load = list(os.getloadavg())
    except Exception:
        load = [0, 0, 0]
    mem = {"total": 0, "avail": 0, "used": 0}
    swap = {"total": 0, "used": 0}
    try:
        mi = {}
        for line in open("/proc/meminfo"):
            m = re.match(r"^(\w+):\s+(\d+)\s*kB", line)
            if m:
                mi[m.group(1)] = int(m.group(2)) * 1024
        mem = {"total": mi.get("MemTotal", 0), "avail": mi.get("MemAvailable", 0),
               "used": max(0, mi.get("MemTotal", 0) - mi.get("MemAvailable", 0))}
        st = mi.get("SwapTotal", 0)
        swap = {"total": st, "used": max(0, st - mi.get("SwapFree", 0))}
    except Exception:
        pass
    try:
        uptime_s = int(float(open("/proc/uptime").read().split()[0]))
    except Exception:
        uptime_s = 0
    try:
        du = shutil.disk_usage("/")
        disk = {"total": du.total, "used": du.used,
                "pct": round(du.used / du.total * 100, 1) if du.total else 0}
    except Exception:
        disk = {"total": 0, "used": 0, "pct": 0}
    return {"load": load, "mem": mem, "swap": swap, "disk": disk,
            "uptime_s": uptime_s, "cpus": os.cpu_count() or 1,
            "self_mb": self_memory_mb()}


_HOST_CACHE = [0, None]


def host_info():
    """Имя хоста и адрес: tailscale, если есть, иначе первый IP из hostname -I."""
    if _HOST_CACHE[1] and time.time() - _HOST_CACHE[0] < 60:
        return _HOST_CACHE[1]
    info = {"name": socket.gethostname(), "ip": ""}
    for cmd in (["tailscale", "ip"], ["hostname", "-I"]):
        try:
            out = subprocess.run(cmd, capture_output=True, text=True, timeout=3).stdout.split()
            if out:
                info["ip"] = out[0]
                break
        except Exception:
            pass
    if not info["ip"]:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
                s.connect(("10.255.255.255", 1))
                info["ip"] = s.getsockname()[0]
        except Exception:
            pass
    _HOST_CACHE[:] = [time.time(), info]
    return info


ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


def tail_log(path, lines=40):
    try:
        size = os.path.getsize(path)
        with open(path, "rb") as f:
            f.seek(max(0, size - 262144))
            content = f.read().decode("utf-8", "ignore")
        return ANSI_RE.sub("", "\n".join(content.splitlines()[-lines:]))
    except Exception:
        return ""


_STATUS = [0, None]
STATUS_TTL = 0.8


def build_status():
    if _STATUS[1] and time.time() - _STATUS[0] < STATUS_TTL:
        return _STATUS[1]
    cfg = load_config()
    svcs = load_services(cfg)
    snap = proc_snapshot()
    uptime = 0.0
    procs = None
    if snap is not None:
        uptime, procs = snap
        pids_by = {sid: find_pids(svc, procs) for sid, svc in svcs.items()}
        port_map = listeners_for([p for ps in pids_by.values() for p in ps])
        services = [service_state(sid, svc, port_map, procs, pids_by[sid], uptime)
                    for sid, svc in svcs.items()]
    else:
        port_map = listeners()
        services = [service_state(sid, svc, port_map) for sid, svc in svcs.items()]
    _STATUS[:] = [time.time(), {
        "system": system_metrics(),
        "services": services,
        "quick": load_quick(cfg),
        "host": host_info(),
        "config": CONFIG_FILE,
    }]
    return _STATUS[1]


def do_action(sid, action):
    services = load_services()
    if sid not in services:
        return 400, {"ok": False, "error": "unknown service"}
    if action not in ACTIONS:
        return 400, {"ok": False, "error": "unknown action"}
    rc, out, err = run(service_cmd(sid, services[sid], action))
    _STATUS[1] = None
    return 200, {
        "ok": rc == 0,
        "action": action,
        "service": sid,
        "rc": rc,
        "output": (out or err or "").strip()[:2000],
    }


# ---------------------------------------------------------------- housekeeping

def cleanup(rules):
    removed = 0
    now = time.time()
    for r in rules or []:
        if not isinstance(r, dict):
            continue
        directory, match = r.get("dir"), r.get("match")
        if not directory or not match:
            continue
        skip = r.get("skip")
        cutoff = now - float(r.get("keep_days", 7)) * 86400
        try:
            names = os.listdir(directory)
        except OSError:
            continue
        for name in names:
            if not re.match(match, name) or (skip and re.match(skip, name)):
                continue
            path = os.path.join(directory, name)
            try:
                if os.path.getmtime(path) < cutoff:
                    shutil.rmtree(path) if os.path.isdir(path) else os.remove(path)
                    removed += 1
            except OSError:
                pass
    return removed


def housekeeping():
    while True:
        try:
            cleanup(load_config().get("_cleanup"))
        except Exception:
            pass
        time.sleep(6 * 3600)


# ---------------------------------------------------------------- http

HTML = r"""<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>{{title}}</title>
<link rel="stylesheet" href="/static/xterm.min.css">
<style>
:root{--bg:oklch(96.8% 0.008 85);--surface:oklch(99% 0.004 85);--surface-2:oklch(94.5% 0.008 85);--ink:oklch(22% 0.01 75);--muted:oklch(44% 0.012 80);--faint:oklch(50% 0.012 80);--line:oklch(88% 0.01 80);--line-2:oklch(80% 0.012 80);--accent:var(--ink);--accent-ink:var(--surface);--ok:oklch(48% 0.11 152);--bad:oklch(49% 0.17 28);--warn:oklch(54% 0.1 82);--code-bg:oklch(95% 0.008 85);--mono:ui-monospace,"SF Mono","JetBrains Mono","Cascadia Mono","IBM Plex Mono",Menlo,Consolas,monospace;--r:4px;--r-sm:3px}
@media (prefers-color-scheme:dark){:root{--bg:oklch(17.5% 0.006 80);--surface:oklch(21% 0.008 80);--surface-2:oklch(25% 0.01 80);--ink:oklch(93% 0.006 85);--muted:oklch(73% 0.01 85);--faint:oklch(65% 0.01 85);--line:oklch(30% 0.01 80);--line-2:oklch(40% 0.012 80);--ok:oklch(78% 0.13 155);--bad:oklch(74% 0.15 28);--warn:oklch(82% 0.12 85);--code-bg:oklch(15.5% 0.006 80)}
}
*{box-sizing:border-box;margin:0;padding:0}
html{color-scheme:light dark}
body{background:var(--bg);color:var(--ink);font-family:var(--mono);font-size:13px;line-height:1.5;padding:24px 22px 44px;max-width:980px;margin:0 auto;-webkit-font-smoothing:antialiased}
a{color:inherit}
button{font:inherit}
.top{display:flex;align-items:center;justify-content:space-between;gap:16px;flex-wrap:wrap;padding-bottom:14px;border-bottom:1px solid var(--ink)}
h1{display:flex;align-items:center;gap:10px;font-size:15px;font-weight:700;letter-spacing:0.22em;text-transform:uppercase}
h1::before{content:"";width:8px;height:8px;background:var(--ink)}
.top-meta{display:flex;align-items:baseline;gap:18px;flex-wrap:wrap;font-size:11.5px}
.top-meta .ip{color:var(--ink)}
.top-meta .uptime{color:var(--muted);font-variant-numeric:tabular-nums}
.top-meta .relay-mem{color:var(--faint);font-variant-numeric:tabular-nums;cursor:help}
.overview{display:grid;grid-template-columns:auto minmax(0,1fr);gap:36px;align-items:end;padding:30px 0 26px}
.hero{display:flex;flex-direction:column;gap:4px}
.hero .numline{display:flex;align-items:baseline;gap:8px}
.hero .num{font-size:60px;font-weight:600;line-height:0.9;letter-spacing:-0.04em;font-variant-numeric:tabular-nums}
.hero .of{font-size:16px;color:var(--muted)}
.hero .cap{margin-top:4px;font-size:10.5px;text-transform:uppercase;letter-spacing:0.1em;color:var(--muted)}
.hero.all-up .num{color:var(--ok)}
.meters{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:22px;align-items:end}
.meter{min-width:0}
.meter[title]{cursor:help}
.mrow{display:flex;justify-content:space-between;align-items:baseline;gap:10px}
.mk{font-size:10px;text-transform:uppercase;letter-spacing:0.1em;color:var(--faint)}
.mv{font-size:12px;color:var(--ink);font-variant-numeric:tabular-nums;white-space:nowrap}
.bar{height:6px;background:var(--line);overflow:hidden;margin-top:9px}
.bar>div{height:100%;width:0;background:var(--ink);transition:width .45s ease,background-color .3s ease;-webkit-mask-image:repeating-linear-gradient(90deg,#000 0 4px,transparent 4px 6px);mask-image:repeating-linear-gradient(90deg,#000 0 4px,transparent 4px 6px)}
.bar.warn>div{background:var(--warn)}
.bar.hot>div{background:var(--bad)}
.panel{background:var(--surface);border:1px solid var(--line-2);border-radius:var(--r);overflow:hidden}
.thead,.srow{display:grid;grid-template-columns:minmax(150px,1fr) 104px 62px 74px 50px 62px 330px;column-gap:14px;align-items:center;padding:0 18px 0 15px}
.thead{padding:9px 18px;border-bottom:1px solid var(--line-2);background:var(--surface);font-size:10px;text-transform:uppercase;letter-spacing:0.1em;color:var(--muted)}
.srow{border-left:3px solid var(--line-2);border-bottom:1px solid var(--line);padding-top:14px;padding-bottom:14px}
.srow:last-child{border-bottom:0}
.srow.up{border-left-color:var(--ok)}
.srow.warn{border-left-color:var(--warn)}
.srow.down{border-left-color:var(--bad)}
.who{min-width:0;display:flex;flex-direction:column;gap:2px}
.name{font-size:13.5px;font-weight:600;letter-spacing:-0.01em;color:var(--ink);overflow-wrap:anywhere}
.desc{font-size:11.5px;color:var(--faint);overflow-wrap:anywhere}
.state{display:inline-flex;align-items:center;gap:8px;justify-self:start;font-size:12px;font-weight:500;white-space:nowrap}
.state::before{content:"";width:6px;height:6px;border-radius:50%;background:currentColor;flex:none;box-shadow:0 0 0 3px color-mix(in oklab,currentColor 18%,transparent)}
.srow.up .state{color:var(--ok)}
.srow.warn .state{color:var(--warn)}
.srow.down .state{color:var(--bad)}
.facts{display:contents}
.facts span{font-size:12px;color:var(--muted);font-variant-numeric:tabular-nums;white-space:nowrap}
.facts .num{color:var(--ink)}
.acts{display:flex;align-items:center;justify-content:flex-start;gap:2px;flex-wrap:wrap}
button.quiet,a.quiet{display:inline-flex;align-items:center;background:transparent;border:0;border-radius:var(--r-sm);padding:5px 7px;min-height:30px;font-size:12px;color:var(--muted);text-decoration:none;cursor:pointer;transition:background-color .12s,color .12s}
button.quiet:hover,a.quiet:hover{background:var(--surface-2);color:var(--ink)}
button.stop:hover{color:var(--bad);background:color-mix(in oklab,var(--bad) 10%,transparent)}
button.go{display:inline-flex;align-items:center;background:var(--ink);color:var(--surface);border:0;border-radius:var(--r-sm);padding:6px 11px;min-height:30px;font-size:12px;font-weight:600;cursor:pointer;transition:background-color .12s,color .12s}
button.go:hover{background:color-mix(in oklab,var(--ink) 82%,var(--bg))}
button:disabled{opacity:.5;cursor:default}
.spinner{width:9px;height:9px;border:1.5px solid var(--line-2);border-top-color:var(--ink);border-radius:50%;animation:rot .7s linear infinite}
@keyframes rot{to{transform:rotate(360deg)}
}
button:focus-visible,a:focus-visible,summary:focus-visible{outline:2px solid var(--ink);outline-offset:2px;border-radius:var(--r-sm)}
.logwrap{grid-column:1 / -1;margin-top:10px}
details>summary{list-style:none;cursor:pointer;user-select:none;display:inline-flex;align-items:center;gap:6px;font-size:10.5px;text-transform:uppercase;letter-spacing:0.08em;color:var(--faint);padding:2px 0}
details>summary::-webkit-details-marker{display:none}
details>summary::before{content:"▸";font-size:9px}
details[open]>summary::before{content:"▾"}
details>summary:hover{color:var(--ink)}
pre.log{margin-top:8px;max-height:200px;overflow:auto;background:var(--code-bg);border:1px solid var(--line);border-radius:var(--r-sm);padding:10px 12px;font-family:var(--mono);font-size:11.5px;line-height:1.55;color:var(--muted);white-space:pre-wrap;word-break:break-word}
.empty{padding:26px 18px;color:var(--muted);font-size:12px}
.empty code{font-family:var(--mono);font-size:11.5px;background:var(--surface-2);padding:1px 5px;border-radius:2px}
.quick{margin-top:16px}
.qhead{padding:9px 18px;border-bottom:1px solid var(--line-2);background:var(--surface);font-size:10px;text-transform:uppercase;letter-spacing:0.1em;color:var(--muted)}
.qrow{display:grid;grid-template-columns:minmax(150px,1fr) auto;gap:14px;align-items:center;padding:13px 18px;border-bottom:1px solid var(--line)}
.qrow:last-child{border-bottom:0}
.qcmd{display:block;margin-top:5px;font-family:var(--mono);font-size:11.5px;color:var(--faint);word-break:break-all}
.qform{display:flex;gap:8px;padding:12px 18px}
.qform input{flex:1;min-width:0;background:var(--bg);color:var(--ink);border:1px solid var(--line-2);border-radius:var(--r-sm);padding:7px 10px;font:inherit;font-size:12px}
.qform input:focus-visible{outline:2px solid var(--ink);outline-offset:1px}
.qform input::placeholder{color:var(--faint)}
.qout{margin:0 18px 16px}
.qout[hidden]{display:none}
@media (max-width:760px){.qrow{grid-template-columns:minmax(0,1fr);row-gap:8px}
.qform{flex-wrap:wrap}
.qform input{flex-basis:100%}
}
.view[hidden]{display:none}
.tabs{display:flex;gap:18px;margin-top:16px;border-bottom:1px solid var(--line-2)}
.tab{appearance:none;background:transparent;border:0;margin:0;padding:10px 4px 8px;margin-bottom:-1px;border-bottom:2px solid transparent;font:inherit;font-size:10.5px;font-weight:600;letter-spacing:0.14em;text-transform:uppercase;color:var(--faint);cursor:pointer;transition:color .12s,border-color .12s}
.tab:hover{color:var(--ink)}
.tab.active{color:var(--ink);border-bottom-color:var(--ink)}
.tab:focus-visible{outline:2px solid var(--ink);outline-offset:2px}
.config-body{padding:14px 18px 16px;display:flex;flex-direction:column;gap:10px}
.config-meta{display:flex;justify-content:space-between;align-items:baseline;gap:12px;flex-wrap:wrap;font-size:11.5px;color:var(--faint)}
.config-meta code{font-family:var(--mono);font-size:11px;color:var(--muted)}
#config-text{width:100%;min-height:320px;max-height:70vh;resize:vertical;background:var(--code-bg);border:1px solid var(--line);border-radius:var(--r-sm);color:var(--ink);font-family:var(--mono);font-size:12px;line-height:1.6;padding:12px;white-space:pre;overflow:auto;tab-size:2}
#config-text:focus-visible{outline:2px solid var(--ink);outline-offset:1px}
.config-actions{display:flex;justify-content:flex-end;gap:8px}
#config-out{margin-left:0;margin-right:0;margin-bottom:0}
.term-head{display:flex;align-items:center;justify-content:space-between;gap:12px}
.term-tools{display:inline-flex;gap:2px}
.term-tools .quiet{padding:3px 7px;min-height:24px;font-size:10.5px;letter-spacing:0.06em;text-transform:uppercase}
.term-shell{background:#0f1011;padding:10px 12px 12px;border-bottom:1px solid var(--line)}
.term-box{height:420px;overflow:hidden}
.term-box .xterm{height:100%}
.term-box .xterm-viewport{overflow-y:auto;background:#0f1011 !important}
@media (max-width:760px){.term-box{height:300px}}

.toast{position:fixed;bottom:20px;left:50%;transform:translateX(-50%) translateY(8px);background:var(--ink);color:var(--surface);padding:9px 14px 9px 13px;border-radius:var(--r-sm);font-size:12px;max-width:min(86vw,620px);opacity:0;pointer-events:none;transition:opacity .18s ease,transform .18s ease;z-index:50;box-shadow:inset 3px 0 0 var(--ok)}
.toast.err{box-shadow:inset 3px 0 0 var(--bad)}
.toast.show{opacity:1;transform:translateX(-50%) translateY(0)}
@media (max-width:860px){.thead,.srow{grid-template-columns:minmax(120px,1fr) 104px 50px 62px 44px 52px 210px;column-gap:8px}
.facts span{font-size:11.5px}
}
@media (max-width:760px){body{padding:18px 14px 36px}
.overview{grid-template-columns:1fr;gap:20px;padding:22px 0 20px}
.hero .num{font-size:48px}
.meters{grid-template-columns:repeat(2,minmax(0,1fr));gap:14px 18px}
.thead{display:none}
.srow{grid-template-columns:minmax(0,1fr) auto;row-gap:8px;padding:14px 14px 14px 11px;column-gap:10px}
.who{grid-column:1;grid-row:1}
.state{grid-column:2;grid-row:1;justify-self:end}
.facts{grid-column:1 / -1;grid-row:2;display:flex;flex-wrap:wrap;gap:4px 14px}
.acts{grid-column:1 / -1;grid-row:3;justify-content:flex-start}
.logwrap{grid-column:1 / -1}
button.quiet,a.quiet{min-height:34px;padding:6px 8px}
button.go{min-height:34px}
}
@media (prefers-reduced-motion:reduce){*,*::before,*::after{animation:none !important;transition:none !important}
}
</style>
</head>
<body>
<header class="top">
  <h1>{{title}}</h1>
  <div class="top-meta">
    <span class="ip" id="host-ip">—</span>
    <span class="uptime" id="uptime">—</span>
    <span class="relay-mem" id="relay-mem" title="Сколько памяти занимает сам процесс панели Relay (RSS)">—</span>
  </div>
</header>

<nav class="tabs" id="tabs" role="tablist" aria-label="Разделы">
  <button type="button" class="tab active" role="tab" data-tab="panel" aria-selected="true">Статусы</button>
  <button type="button" class="tab" role="tab" data-tab="cmd" aria-selected="false">Консоль</button>
  <button type="button" class="tab" role="tab" data-tab="config" aria-selected="false">Конфиг</button>
</nav>

<section class="overview view" data-view="panel">
  <div class="hero" id="hero">
    <div class="numline"><span class="num" id="up-num">—</span><span class="of" id="of-num">из —</span></div>
    <div class="cap">сервисов работают</div>
  </div>
  <div class="meters">
    <div class="meter" title="Занятая оперативная память: MemTotal − MemAvailable">
      <div class="mrow"><span class="mk">Память</span><span class="mv" id="mem-v">—</span></div>
      <div class="bar" id="mem-bar"><div></div></div>
    </div>
    <div class="meter" title="Использованная swap-память">
      <div class="mrow"><span class="mk">Swap</span><span class="mv" id="swap-v">—</span></div>
      <div class="bar" id="swap-bar"><div></div></div>
    </div>
    <div class="meter" title="Занято на корневом разделе /">
      <div class="mrow"><span class="mk">Диск</span><span class="mv" id="disk-v">—</span></div>
      <div class="bar" id="disk-bar"><div></div></div>
    </div>
    <div class="meter" title="Load average за 1 минуту — среднее число процессов в очереди на CPU. 1.0 на каждое ядро = полная загрузка; полоска показывает долю от числа ядер.">
      <div class="mrow"><span class="mk">Нагрузка (1 мин)</span><span class="mv" id="load-v">—</span></div>
      <div class="bar" id="load-bar"><div></div></div>
    </div>
  </div>
</section>

<main class="panel view" data-view="panel">
  <div class="thead" aria-hidden="true">
    <span>сервис</span>
    <span>состояние</span>
    <span>PID</span>
    <span>память</span>
    <span>CPU</span>
    <span>порт</span>
    <span></span>
  </div>
  <div id="rows"></div>
</main>

<section class="panel quick view" id="view-cmd" data-view="cmd" hidden aria-label="Консоль">
  <div class="qhead term-head">
    <span>Терминал</span>
    <span class="term-tools">
      <button type="button" class="quiet" id="term-clear" title="Очистить экран (Ctrl+L)">Очистить</button>
      <button type="button" class="quiet" id="term-reconnect" title="Переподключить терминал">Переподключить</button>
    </span>
  </div>
  <div class="term-shell">
    <div class="term-box" id="term" aria-label="Терминал"></div>
  </div>
  <div class="qhead">Быстрые процессы</div>
  <div id="quick-list"></div>
  <form id="quick-form" class="qform" autocomplete="off">
    <input id="q-name" placeholder="название" maxlength="80" required>
    <input id="q-cmd" placeholder="команда — sh -c" maxlength="1000" required>
    <button type="submit" class="go">Добавить</button>
  </form>
</section>

<section class="panel quick view" data-view="config" hidden aria-label="Конфиг">
  <div class="qhead">Конфиг</div>
  <div class="config-body">
    <div class="config-meta">
      <span>Редактор конфига · <code id="config-path">—</code></span>
      <span id="config-state">—</span>
    </div>
    <textarea id="config-text" spellcheck="false" aria-label="Содержимое конфига"></textarea>
    <div class="config-actions">
      <button type="button" class="quiet" id="config-reload">Обновить</button>
      <button type="button" class="go" id="config-save">Сохранить</button>
    </div>
    <pre class="log qout" id="config-out" hidden></pre>
  </div>
</section>
<div class="toast" id="toast" role="status" aria-live="polite"></div>

<script src="/static/xterm.min.js"></script>
<script src="/static/addon-fit.min.js"></script>
<script>
const $ = (id) => document.getElementById(id);
const openLogs = new Set();
const LOG_CACHE = {};
let lastData = null;
let busy = {};
const gb = (b) => (b / 1073741824).toFixed(2);
const esc = (s) => String(s).replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const up = (s) => {
const d = Math.floor(s / 86400), h = Math.floor(s % 86400 / 3600), m = Math.floor(s % 3600 / 60);
return (d ? d + "д " : "") + h + "ч " + m + "м";
};
const setBar = (id, r) => {
const el = $(id), fill = el.firstElementChild;
r = Math.max(0, Math.min(1, r || 0));
fill.style.width = (r * 100).toFixed(0) + "%";
el.className = "bar" + (r > .88 ? " hot" : r > .7 ? " warn" : "");
};
const BUSY_VERB = { start: "запускаю", stop: "останавливаю", restart: "перезапускаю" };
const DONE_VERB = { start: "запущен", stop: "остановлен", restart: "перезапущен" };
function toast(msg, kind) {
const t = $("toast");
t.textContent = msg;
t.className = "toast show" + (kind ? " " + kind : "");
clearTimeout(t._t);
t._t = setTimeout(() => t.className = "toast", 3500);
}
async function refresh() {
try {
const d = await (await fetch("/api/status")).json();
render(d);
} catch (e) {}
}
function renderSystem(s, host) {
$("host-ip").textContent = host.ip || host.name || "—";
$("uptime").textContent = up(s.uptime_s);
$("mem-v").textContent = gb(s.mem.used) + " / " + gb(s.mem.total) + " GB";
setBar("mem-bar", s.mem.total ? s.mem.used / s.mem.total : 0);
$("swap-v").textContent = gb(s.swap.used) + " / " + gb(s.swap.total) + " GB";
setBar("swap-bar", s.swap.total ? s.swap.used / s.swap.total : 0);
$("disk-v").textContent = (s.disk.used ? (s.disk.used / 1073741824).toFixed(0) + " / " + (s.disk.total / 1073741824).toFixed(0) + " GB " : "") + "(" + Math.round(s.disk.pct) + "%)";
setBar("disk-bar", s.disk.pct / 100);
$("load-v").textContent = s.load[0].toFixed(2) + " из " + s.cpus + " ядер";
setBar("load-bar", s.load[0] / s.cpus);
$("relay-mem").textContent = s.self_mb != null ? "Relay " + s.self_mb + " MB" : "";
}
async function refreshSystem() {
try {
const d = await (await fetch("/api/system")).json();
renderSystem(d.system, d.host);
} catch (e) {}
}
function actionsHTML(svc) {
if (busy[svc.id]) {
return `<button type="button" class="quiet" disabled data-svc="${esc(svc.id)}" data-act="${esc(busy[svc.id])}"><span class="spinner" style="margin-right:6px"></span>${BUSY_VERB[busy[svc.id]] || "…"}</button>`;
}
let html = "";
if (svc.process_alive) {
html += `<button type="button" class="quiet stop" data-svc="${esc(svc.id)}" data-act="stop">Остановить</button>`;
html += `<button type="button" class="quiet" data-svc="${esc(svc.id)}" data-act="restart">Перезапустить</button>`;
} else {
html += `<button type="button" class="go" data-svc="${esc(svc.id)}" data-act="start">Запустить</button>`;
}
if (svc.dash_url) {
html += `<a class="quiet" target="_blank" rel="noopener" href="${esc(svc.dash_url.replace("127.0.0.1", location.hostname))}">Открыть</a>`;
}
return html;
}
function render(d) {
lastData = d;
renderQuick(d.quick);
const active = document.activeElement;
const focusKey = active && active.closest && active.closest("#rows") && active.dataset.act
? { svc: active.dataset.svc, act: active.dataset.act } : null;
renderSystem(d.system, d.host);
const total = d.services.length;
const upCount = d.services.filter(x => x.running).length;
$("up-num").textContent = upCount;
$("of-num").textContent = "из " + total;
$("hero").className = "hero " + (total === 0 ? "" : upCount === total ? "all-up" : "has-down");
const wrap = $("rows");
if (!total) {
wrap.innerHTML = `<div class="empty">Сервисов пока нет. Добавьте их в <code>${esc(d.config || "services.json")}</code> — панель подхватит изменения без перезапуска.</div>`;
return;
}
const scrollPos = {};
wrap.querySelectorAll("details[open]").forEach(det => {
const pre = det.querySelector("pre");
scrollPos[det.dataset.id] = pre ? pre.scrollTop : 0;
});
const frag = document.createDocumentFragment();
for (const svc of d.services) {
const st = svc.running ? "up" : (svc.process_alive ? "warn" : "down");
const label = st === "up" ? "работает" : st === "warn" ? "не отвечает" : "остановлен";
const mem = svc.rss_mb != null
? (svc.rss_mb >= 1024 ? (svc.rss_mb / 1024).toFixed(1) + " GB" : Math.round(svc.rss_mb) + " MB")
: "—";
const cpu = (svc.cpu_pct != null && svc.running) ? Math.round(svc.cpu_pct) + "%" : "—";
const row = document.createElement("div");
row.className = "srow " + st;
row.dataset.id = svc.id;
row.innerHTML = `
<div class="who">
<span class="name">${esc(svc.name)}</span>
${svc.desc ? `<span class="desc">${esc(svc.desc)}</span>` : ""}
</div>
<div class="state">${label}</div>
<div class="facts">
<span class="num">${svc.pid != null ? svc.pid : "—"}</span>
<span>${mem}</span>
<span>${cpu}</span>
<span>${svc.port ? ":" + svc.port : "—"}</span>
</div>
<div class="acts">${actionsHTML(svc)}</div>
${svc.has_log ? `<div class="logwrap"><details data-id="${esc(svc.id)}" ${openLogs.has(svc.id) ? "open" : ""}><summary>Логи</summary><pre class="log">${esc(LOG_CACHE[svc.id] || "…")}</pre></details></div>` : ""}`;
row.querySelectorAll("button").forEach(b => b.addEventListener("click", () => act(b.dataset.svc, b.dataset.act)));
const det = row.querySelector("details");
if (det) {
const pre = det.querySelector("pre");
det.addEventListener("toggle", () => {
if (det.open) { openLogs.add(svc.id); loadLog(svc.id, pre); }
else openLogs.delete(svc.id);
});
if (det.open && LOG_CACHE[svc.id] == null) loadLog(svc.id, pre);
}
frag.appendChild(row);
}
wrap.replaceChildren(frag);
wrap.querySelectorAll("details[open]").forEach(det => {
const st = scrollPos[det.dataset.id];
if (st != null) {
const pre = det.querySelector("pre");
if (pre) pre.scrollTop = st;
}
});
if (focusKey) {
const again = wrap.querySelector(`[data-svc="${CSS.escape(focusKey.svc)}"][data-act="${CSS.escape(focusKey.act)}"]`);
if (again) again.focus({ preventScroll: true });
}
}
async function loadLog(id, el) {
try {
const d = await (await fetch("/api/log?service=" + encodeURIComponent(id))).json();
LOG_CACHE[id] = d.log || "(пусто)";
} catch (e) { LOG_CACHE[id] = "(ошибка загрузки)"; }
if (el) el.textContent = LOG_CACHE[id];
}
async function act(service, action) {
if (busy[service]) return;
busy[service] = action;
if (lastData) render(lastData);
const name = (lastData && lastData.services.find(x => x.id === service) || {}).name || service;
try {
const r = await fetch("/api/action", {
method: "POST", headers: {"Content-Type": "application/json"},
body: JSON.stringify({service, action}),
});
const d = await r.json();
if (d.ok) toast(`${name}: ${DONE_VERB[action] || "готово"}`, "ok");
else toast(`Не удалось ${action === "start" ? "запустить" : action === "stop" ? "остановить" : "перезапустить"} ${name}${d.output ? ": " + d.output.slice(0, 120) : ""}`, "err");
} catch (e) {
toast("Сервер не ответил на запрос", "err");
} finally {
delete busy[service];
delete LOG_CACHE[service];
setTimeout(refresh, 400);
}
}
const post = async (url, body) => {
const r = await fetch(url, {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(body)});
return await r.json();
};
let lastQuick = null;
let quickItems = [];
let busyQuick = false;
let term = null, termWs = null, termFit = null, termOpened = false;
function termInit() {
if (term) return;
term = new Terminal({
cursorBlink: true,
fontFamily: '"JetBrains Mono","SF Mono","Cascadia Mono","IBM Plex Mono",Menlo,Consolas,monospace',
fontSize: 13,
lineHeight: 1.25,
scrollback: 5000,
convertEol: false,
theme: {background: "#0f1011", foreground: "#d7d7d7", cursor: "#d7d7d7", cursorAccent: "#0f1011",
selectionBackground: "#3a3d41", black: "#0f1011", red: "#e06c75", green: "#98c379",
yellow: "#d8a657", blue: "#61afef", magenta: "#c678dd", cyan: "#56b6c2", white: "#d7d7d7",
brightBlack: "#5c6370", brightRed: "#e06c75", brightGreen: "#98c379", brightYellow: "#d8a657",
brightBlue: "#61afef", brightMagenta: "#c678dd", brightCyan: "#56b6c2", brightWhite: "#ffffff"},
});
termFit = new FitAddon.FitAddon();
term.loadAddon(termFit);
term.open($("term"));
term.onData((d) => { if (termWs && termWs.readyState === 1) termWs.send(JSON.stringify({t: "i", d})); });
term.attachCustomKeyEventHandler((ev) => {
if (ev.type === "keydown" && ev.ctrlKey && ev.shiftKey && ev.key.toLowerCase() === "v") {
navigator.clipboard.readText().then((txt) => {
if (txt && termWs && termWs.readyState === 1) termWs.send(JSON.stringify({t: "i", d: txt}));
}).catch(() => {});
return false;
}
return true;
});
try { new ResizeObserver(() => termResize()).observe($("term")); } catch (e) {}
window.addEventListener("resize", termResize);
termResize();
}
function termResize() {
if (!term || !termFit) return;
const box = $("term");
if (!box.offsetParent || box.offsetWidth < 20) return;
try { termFit.fit(); } catch (e) { return; }
if (termWs && termWs.readyState === 1) termWs.send(JSON.stringify({t: "r", r: term.rows, c: term.cols}));
}
function termConnect() {
if (term && termWs && (termWs.readyState === 0 || termWs.readyState === 1)) return;
termInit();
const proto = location.protocol === "https:" ? "wss:" : "ws:";
const url = `${proto}//${location.host}/ws/term?cols=${term.cols || 80}&rows=${term.rows || 24}`;
const ws = new WebSocket(url);
ws.binaryType = "arraybuffer";
termWs = ws;
ws.onopen = () => {
termOpened = true;
term.focus();
if (termWs === ws) ws.send(JSON.stringify({t: "r", r: term.rows, c: term.cols}));
};
ws.onmessage = (ev) => {
if (typeof ev.data === "string") term.write(ev.data);
else term.write(new Uint8Array(ev.data));
};
ws.onclose = () => {
if (termWs === ws) { termWs = null; term.write("\r\n\x1b[33m[соединение закрыто]\x1b[0m\r\n"); }
};
ws.onerror = () => {};
}
function termEnsure(tab) {
if (tab === "cmd") {
if (!termOpened) setTimeout(() => { termResize(); termConnect(); setTimeout(termResize, 120); }, 30);
else setTimeout(() => { termResize(); if (!termWs || termWs.readyState > 1) termConnect(); term && term.focus(); }, 30);
} else if (termWs && termWs.readyState === 1) {
termWs.send(JSON.stringify({t: "r", r: term.rows, c: term.cols}));
}
}
function quickSendToTerm(q) {
termEnsure("cmd");
const send = () => {
if (termWs && termWs.readyState === 1) {
term.write(`\r\n\x1b[36m# ${q.name}\x1b[0m\r\n`);
termWs.send(JSON.stringify({t: "i", d: q.command + "\n"}));
term.focus();
} else toast("Терминал ещё подключается…", "err");
};
if (termWs && termWs.readyState === 1) send();
else { termConnect(); let n = 0; const t = setInterval(() => { if (termWs && termWs.readyState === 1 || ++n > 40) { clearInterval(t); send(); } }, 50); }
}
function renderQuick(items) {
quickItems = items || [];
const key = JSON.stringify(items || []);
if (key === lastQuick) return;
lastQuick = key;
const wrap = $("quick-list");
if (!items || !items.length) {
wrap.innerHTML = `<div class="empty">Свои команды появятся здесь — добавьте их ниже или ключом <code>_quick</code> в конфиге.</div>`;
return;
}
const frag = document.createDocumentFragment();
items.forEach((q, i) => {
const row = document.createElement("div");
row.className = "qrow";
row.innerHTML = `<div class="who"><span class="name">${esc(q.name)}</span>${q.desc ? `<span class="desc">${esc(q.desc)}</span>` : ""}<code class="qcmd">${esc(q.command)}</code></div>
<div class="acts"><button type="button" class="quiet" data-qa="run" data-i="${i}">Запустить</button><button type="button" class="quiet stop" data-qa="del" data-i="${i}">Удалить</button></div>`;
row.querySelectorAll("button").forEach(b => b.addEventListener("click", () => quickBtn(b.dataset.qa, i, b)));
frag.appendChild(row);
});
wrap.replaceChildren(frag);
}
async function quickBtn(action, i, btn) {
if (action === "del") {
if (busyQuick) return;
if (!window.confirm("Удалить процесс из конфига?")) return;
busyQuick = true;
try {
const d = await post("/api/quick", {action: "delete", index: i});
if (d && d.ok) { toast("Процесс удалён", "ok"); lastQuick = null; }
else toast(d && d.error ? d.error : "Не удалось удалить", "err");
} catch (e) { toast("Сервер не ответил на запрос", "err"); }
busyQuick = false;
lastQuick = null;
refresh();
return;
}
const q = quickItems[i];
if (!q) return;
if (btn) btn.disabled = true;
quickSendToTerm(q);
setTimeout(() => { if (btn) btn.disabled = false; }, 900);
}
$("quick-form").addEventListener("submit", async (ev) => {
ev.preventDefault();
const name = $("q-name").value.trim(), command = $("q-cmd").value.trim();
if (!name || !command || busyQuick) return;
busyQuick = true;
try {
const d = await post("/api/quick", {action: "add", name, command});
if (d && d.ok) {
$("q-name").value = ""; $("q-cmd").value = "";
toast("Процесс добавлен", "ok");
lastQuick = null; refresh();
} else toast(d && d.error ? d.error : "Не удалось добавить", "err");
} catch (e) { toast("Сервер не ответил на запрос", "err"); }
busyQuick = false;
});
let configLoaded = null;
let configBusy = false;
let activeTab = "panel";
const tabsEl = $("tabs");
function setConfigState(text) { $("config-state").textContent = text; }
function switchTab(name) {
activeTab = name;
tabsEl.querySelectorAll(".tab").forEach(b => {
const on = b.dataset.tab === name;
b.classList.toggle("active", on);
b.setAttribute("aria-selected", on);
});
document.querySelectorAll(".view").forEach(v => { v.hidden = v.dataset.view !== name; });
try { localStorage.setItem("relay-tab", name); } catch (e) {}
if (name === "config" && configLoaded === null) loadConfig();
termEnsure(name);
setPolling(name === "panel");
}
tabsEl.querySelectorAll(".tab").forEach(b => b.addEventListener("click", () => switchTab(b.dataset.tab)));
$("term-clear").addEventListener("click", () => { if (term) { term.clear(); term.focus(); } });
$("term-reconnect").addEventListener("click", () => {
if (termWs && termWs.readyState <= 1) termWs.send(JSON.stringify({t: "close"}));
if (termWs) { try { termWs.close(); } catch (e) {} }
termWs = null; termOpened = false;
setTimeout(() => { termResize(); termConnect(); setTimeout(termResize, 120); }, 60);
});
async function loadConfig() {
setConfigState("загружается…");
try {
const d = await (await fetch("/api/config")).json();
if (d.error) { setConfigState("ошибка: " + d.error); return; }
$("config-path").textContent = d.path || "—";
$("config-text").value = d.text || "";
configLoaded = d.text || "";
$("config-out").hidden = true;
setConfigState("загружено");
} catch (e) { setConfigState("сервер не ответил"); }
}
async function saveConfig() {
if (configBusy) return;
configBusy = true;
const btn = $("config-save"), out = $("config-out");
btn.disabled = true;
out.hidden = true;
try {
const d = await post("/api/config", {text: $("config-text").value});
if (d && d.ok) {
configLoaded = $("config-text").value;
setConfigState("сохранено");
toast("Конфиг сохранён", "ok");
lastQuick = null;
refresh();
} else {
setConfigState("не сохранено");
out.textContent = (d && d.error) || "не удалось сохранить";
out.hidden = false;
toast("Конфиг не сохранён", "err");
}
} catch (e) {
setConfigState("сервер не ответил");
toast("Сервер не ответил на запрос", "err");
}
configBusy = false;
btn.disabled = false;
}
$("config-text").addEventListener("input", () => {
setConfigState($("config-text").value === configLoaded ? "загружено" : "есть несохранённые изменения");
});
$("config-reload").addEventListener("click", loadConfig);
$("config-save").addEventListener("click", saveConfig);
let savedTab = "panel";
try { savedTab = localStorage.getItem("relay-tab") || "panel"; } catch (e) {}
let pollTimer = null, sysTimer = null, pollBusy = false, sysBusy = false;
async function pollTick() {
pollTimer = null;
if (document.visibilityState !== "visible" || activeTab !== "panel") return;
if (!pollBusy) {
pollBusy = true;
await refresh();
pollBusy = false;
}
pollTimer = setTimeout(pollTick, 1000);
}
async function sysTick() {
sysTimer = null;
if (document.visibilityState !== "visible" || activeTab !== "panel") return;
if (!sysBusy) {
sysBusy = true;
await refreshSystem();
sysBusy = false;
}
sysTimer = setTimeout(sysTick, 500);
}
function setPolling(on) {
if (on && document.visibilityState === "visible" && activeTab === "panel") {
if (!pollBusy) { pollBusy = true; refresh().finally(() => { pollBusy = false; }); }
if (!pollTimer) pollTimer = setTimeout(pollTick, 1000);
if (!sysTimer) sysTimer = setTimeout(sysTick, 500);
} else {
clearTimeout(pollTimer);
pollTimer = null;
clearTimeout(sysTimer);
sysTimer = null;
}
}
document.addEventListener("visibilitychange", () => setPolling(document.visibilityState === "visible"));
switchTab(["panel", "cmd", "config"].includes(savedTab) ? savedTab : "panel");
</script>
</body>
</html>
"""

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "Relay/3.1"

    def _send(self, code, body, content_type="application/json", cache="no-store"):
        data = body.encode("utf-8") if isinstance(body, str) else body
        enc = ""
        if len(data) > 1024 and "gzip" in (self.headers.get("Accept-Encoding") or ""):
            data = gzip.compress(data, 6)
            enc = "gzip"
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", cache)
        self.send_header("Vary", "Accept-Encoding")
        if enc:
            self.send_header("Content-Encoding", enc)
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/ws/term" and (self.headers.get("Upgrade") or "").lower() == "websocket":
            ws_terminal(self, parse_qs(urlsplit(self.path).query))
            return
        if path in ("/", "/index.html"):
            page = HTML.replace("{{title}}", html.escape(panel_title()))
            self._send(200, page, "text/html; charset=utf-8")
            return
        for fname, ctype in (("xterm.min.js", "application/javascript; charset=utf-8"),
                             ("addon-fit.min.js", "application/javascript; charset=utf-8"),
                             ("xterm.min.css", "text/css; charset=utf-8")):
            if path == "/static/" + fname:
                data = _relay_static(fname)
                if data:
                    self._send(200, data, ctype, cache="public, max-age=86400")
                else:
                    self._send(404, json.dumps({"error": "not found"}))
                return
        if path == "/api/system":
            self._send(200, json.dumps({"system": system_metrics(), "host": host_info()},
                                       ensure_ascii=False))
            return
        if path == "/api/status":
            self._send(200, json.dumps(build_status(), ensure_ascii=False))
            return
        if path == "/api/log":
            qs = parse_qs(urlsplit(self.path).query)
            svc = load_services().get((qs.get("service") or [""])[0])
            if svc:
                log = tail_log(svc.get("log_file", ""), svc.get("log_lines", 40))
                self._send(200, json.dumps({"log": log}, ensure_ascii=False))
            else:
                self._send(400, json.dumps({"error": "unknown service"}))
            return
        if path == "/api/config":
            text, err = read_config_text()
            if err:
                self._send(500, json.dumps({"error": err}))
                return
            self._send(200, json.dumps({"path": CONFIG_FILE, "text": text}, ensure_ascii=False))
            return
        self._send(404, json.dumps({"error": "not found"}))

    def do_POST(self):
        if urlsplit(self.path).path == "/api/action":
            try:
                n = min(int(self.headers.get("Content-Length", "0")), 65536)
                data = json.loads(self.rfile.read(n).decode("utf-8"))
            except Exception:
                self._send(400, json.dumps({"ok": False, "error": "bad json"}))
                return
            code, payload = do_action(data.get("service", ""), data.get("action", ""))
            self._send(code, json.dumps(payload, ensure_ascii=False))
            return
        if urlsplit(self.path).path == "/api/quick":
            try:
                n = min(int(self.headers.get("Content-Length", "0")), 65536)
                data = json.loads(self.rfile.read(n).decode("utf-8"))
            except Exception:
                self._send(400, json.dumps({"ok": False, "error": "bad json"}))
                return
            code, payload = quick_action(data if isinstance(data, dict) else {})
            self._send(code, json.dumps(payload, ensure_ascii=False))
            return
        if urlsplit(self.path).path == "/api/config":
            try:
                n = min(int(self.headers.get("Content-Length", "0")), 300000)
                data = json.loads(self.rfile.read(n).decode("utf-8"))
            except Exception:
                self._send(400, json.dumps({"ok": False, "error": "bad json"}))
                return
            text = data.get("text") if isinstance(data, dict) else None
            if not isinstance(text, str) or not text.strip():
                self._send(400, json.dumps({"ok": False, "error": "пустой конфиг"}))
                return
            code, payload = save_config_text(text)
            self._send(code, json.dumps(payload, ensure_ascii=False))
            return
        self._send(404, json.dumps({"error": "not found"}))


class RedirectHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def do_GET(self):
        host = (self.headers.get("Host") or f"{HOST}:{PORT}").split(":")[0]
        self.send_response(302)
        self.send_header("Location", f"http://{host}:{PORT}{self.path}")
        self.send_header("Content-Length", "0")
        self.end_headers()

    do_HEAD = do_GET


def start_redirect():
    if not REDIRECT_PORT or REDIRECT_PORT == PORT:
        return False
    try:
        srv = ThreadingHTTPServer((HOST, REDIRECT_PORT), RedirectHandler)
        srv.allow_reuse_address = True
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        print(f"redirect :{REDIRECT_PORT} -> :{PORT}", flush=True)
        return True
    except Exception as e:
        print(f"redirect :{REDIRECT_PORT} не запущен: {e}", flush=True)
        return False


def main():
    if load_config().get("_cleanup"):
        threading.Thread(target=housekeeping, daemon=True).start()
    start_redirect()
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    server.allow_reuse_address = True
    print(f"{panel_title()}: http://{HOST}:{PORT}  ({len(load_services())} сервисов)", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
