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
import gzip
import html
import json
import os
import re
import shutil
import socket
import subprocess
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
    if action == "run":
        try:
            q = items[int(data.get("index"))]
        except Exception:
            return 400, {"ok": False, "error": "unknown quick process"}
        rc, out, err = run(["sh", "-c", q["command"]], timeout=int(data.get("timeout") or 120))
        return 200, {"ok": rc == 0, "rc": rc, "name": q["name"],
                     "output": (out or err or "").strip()[-4000:]}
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
    if action == "delete":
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


# ---------------------------------------------------------------- processes

def run(cmd, timeout=150):
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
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


def find_pids(svc):
    pids = []
    for pat in svc.get("pid_patterns") or []:
        for pid in pgrep(pat):
            if pid not in pids and alive(pid):
                pids.append(pid)
    if not pids and svc.get("pid_file"):
        try:
            pid = int(open(svc["pid_file"]).read().strip())
            if alive(pid):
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


def group_info(pids):
    """Сводка по процессам: один ps на все pid группы."""
    if not pids:
        return None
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


def health_check(urls):
    if not urls:
        return None  # нет HTTP-проверки — здоровье определяем по процессу
    for url in urls:
        try:
            with urlopen(url, timeout=3) as r:
                body = r.read(300).decode("utf-8", "ignore")
                return {"ok": True, "detail": " ".join(body.split())[:120]}
        except Exception:
            continue
    return {"ok": False, "detail": "no response"}


# ---------------------------------------------------------------- state

def service_state(sid, svc, port_map=None):
    pids = find_pids(svc)
    running = bool(pids)
    info = group_info(pids) if running else None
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


def system_metrics():
    try:
        parts = open("/proc/loadavg").read().split()
        load = [float(parts[0]), float(parts[1]), float(parts[2])]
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
        p = subprocess.run(["df", "-B1", "/"], capture_output=True, text=True, timeout=5)
        line = p.stdout.splitlines()[-1].split()
        total, used = int(line[1]), int(line[2])
        disk = {"total": total, "used": used, "pct": round(used / total * 100, 1) if total else 0}
    except Exception:
        disk = {"total": 0, "used": 0, "pct": 0}
    return {"load": load, "mem": mem, "swap": swap, "disk": disk,
            "uptime_s": uptime_s, "cpus": os.cpu_count() or 1}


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


def build_status():
    if _STATUS[1] and time.time() - _STATUS[0] < 2:
        return _STATUS[1]
    cfg = load_config()
    port_map = listeners()
    services = [service_state(sid, svc, port_map) for sid, svc in load_services(cfg).items()]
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
.overview{display:grid;grid-template-columns:auto minmax(0,1fr);gap:36px;align-items:end;padding:30px 0 26px}
.hero{display:flex;flex-direction:column;gap:4px}
.hero .numline{display:flex;align-items:baseline;gap:8px}
.hero .num{font-size:60px;font-weight:600;line-height:0.9;letter-spacing:-0.04em;font-variant-numeric:tabular-nums}
.hero .of{font-size:16px;color:var(--muted)}
.hero .cap{margin-top:4px;font-size:10.5px;text-transform:uppercase;letter-spacing:0.1em;color:var(--muted)}
.hero.all-up .num{color:var(--ok)}
.meters{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:22px;align-items:end}
.meter{min-width:0}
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
.qform{display:flex;gap:8px;padding:12px 18px;border-top:1px solid var(--line)}
.qform input{flex:1;min-width:0;background:var(--bg);color:var(--ink);border:1px solid var(--line-2);border-radius:var(--r-sm);padding:7px 10px;font:inherit;font-size:12px}
.qform input:focus-visible{outline:2px solid var(--ink);outline-offset:1px}
.qform input::placeholder{color:var(--faint)}
.qout{margin:0 18px 16px}
.qout[hidden]{display:none}
@media (max-width:760px){.qrow{grid-template-columns:minmax(0,1fr);row-gap:8px}
.qform{flex-wrap:wrap}
.qform input{flex-basis:100%}
}
.footer{margin-top:16px;color:var(--faint);font-size:11px}
.footer code{font-family:var(--mono);font-size:11px;color:var(--muted)}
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
  </div>
</header>

<section class="overview">
  <div class="hero" id="hero">
    <div class="numline"><span class="num" id="up-num">—</span><span class="of" id="of-num">из —</span></div>
    <div class="cap">сервисов работают</div>
  </div>
  <div class="meters">
    <div class="meter">
      <div class="mrow"><span class="mk">Память</span><span class="mv" id="mem-v">—</span></div>
      <div class="bar" id="mem-bar"><div></div></div>
    </div>
    <div class="meter">
      <div class="mrow"><span class="mk">Swap</span><span class="mv" id="swap-v">—</span></div>
      <div class="bar" id="swap-bar"><div></div></div>
    </div>
    <div class="meter">
      <div class="mrow"><span class="mk">Диск</span><span class="mv" id="disk-v">—</span></div>
      <div class="bar" id="disk-bar"><div></div></div>
    </div>
    <div class="meter">
      <div class="mrow"><span class="mk">Load</span><span class="mv" id="load-v">—</span></div>
      <div class="bar" id="load-bar"><div></div></div>
    </div>
  </div>
</section>

<main class="panel">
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

<section class="panel quick" aria-label="Быстрые процессы">
  <div class="qhead">Быстрые процессы</div>
  <div id="quick-list"></div>
  <form id="quick-form" class="qform" autocomplete="off">
    <input id="q-name" placeholder="название" maxlength="80" required>
    <input id="q-cmd" placeholder="команда — sh -c" maxlength="1000" required>
    <button type="submit" class="go">Добавить</button>
  </form>
  <pre class="log qout" id="q-out" hidden></pre>
</section>
<div class="footer">Сервисы перечислены в <code>{{config}}</code></div>
<div class="toast" id="toast" role="status" aria-live="polite"></div>

<script>
const $ = (id) => document.getElementById(id);
const openLogs = new Set();
const LOG_CACHE = {};
let lastData = null;
let busy = {};
const gb = (b) => (b / 1073741824).toFixed(1);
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
function actionsHTML(svc) {
if (busy[svc.id]) {
return `<button type="button" class="quiet" disabled data-svc="${esc(svc.id)}" data-act="${esc(busy[svc.id])}"><span class="spinner" style="margin-right:6px"></span>${BUSY_VERB[busy[svc.id]] || "…"}</button>`;
}
let html = "";
if (svc.running) {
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
const s = d.system;
$("host-ip").textContent = d.host.ip || d.host.name || "—";
$("uptime").textContent = up(s.uptime_s);
$("mem-v").textContent = gb(s.mem.used) + " / " + gb(s.mem.total) + " GB";
setBar("mem-bar", s.mem.total ? s.mem.used / s.mem.total : 0);
$("swap-v").textContent = gb(s.swap.used) + " / " + gb(s.swap.total) + " GB";
setBar("swap-bar", s.swap.total ? s.swap.used / s.swap.total : 0);
$("disk-v").textContent = (s.disk.used ? (s.disk.used / 1073741824).toFixed(0) + " / " + (s.disk.total / 1073741824).toFixed(0) + " GB " : "") + "(" + Math.round(s.disk.pct) + "%)";
setBar("disk-bar", s.disk.pct / 100);
$("load-v").textContent = s.load[0].toFixed(1) + " из " + s.cpus;
setBar("load-bar", s.load[0] / s.cpus);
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
let busyQuick = false;
function renderQuick(items) {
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
if (busyQuick) return;
if (action === "del") {
if (!window.confirm("Удалить процесс из конфига?")) return;
busyQuick = true;
try {
const d = await post("/api/quick", {action: "del", index: i});
if (d && d.ok) { toast("Процесс удалён", "ok"); lastQuick = null; }
else toast(d && d.error ? d.error : "Не удалось удалить", "err");
} catch (e) { toast("Сервер не ответил на запрос", "err"); }
busyQuick = false;
lastQuick = null;
refresh();
return;
}
busyQuick = true;
btn.disabled = true;
const out = $("q-out");
out.hidden = false;
out.textContent = "выполняется…";
try {
const d = await post("/api/quick", {action: "run", index: i});
if (d && d.ok) {
out.textContent = d.output || "(пусто)";
toast(`${d.name || "Процесс"}: готово`, "ok");
} else {
out.textContent = "(код " + (d && d.rc != null ? d.rc : "?") + ")\n" + ((d && (d.output || d.error)) || "(пусто)");
toast("Процесс завершился с ошибкой", "err");
}
} catch (e) {
out.textContent = "Сервер не ответил на запрос";
toast("Сервер не ответил на запрос", "err");
}
busyQuick = false;
btn.disabled = false;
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
refresh();
setInterval(refresh, 5000);
</script>
</body>
</html>
"""

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "Relay/3.1"

    def _send(self, code, body, content_type="application/json"):
        data = body.encode("utf-8") if isinstance(body, str) else body
        enc = ""
        if len(data) > 1024 and "gzip" in (self.headers.get("Accept-Encoding") or ""):
            data = gzip.compress(data, 6)
            enc = "gzip"
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Vary", "Accept-Encoding")
        if enc:
            self.send_header("Content-Encoding", enc)
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass

    def do_GET(self):
        path = urlsplit(self.path).path
        if path in ("/", "/index.html"):
            page = (HTML.replace("{{title}}", html.escape(panel_title()))
                        .replace("{{config}}", html.escape(CONFIG_FILE)))
            self._send(200, page, "text/html; charset=utf-8")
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
