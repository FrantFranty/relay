#!/usr/bin/env python3
"""relay — консольный компаньон панели Relay: статус, логи, перезапуск, обновления.

Окружение: RELAY_HOME — папка панели (по умолчанию рядом со скриптом),
RELAY_HOST / RELAY_PORT — адрес панели (по умолчанию 127.0.0.1:8090).
"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

HOME = Path(os.environ.get("RELAY_HOME") or Path(__file__).resolve().parent)
APP = HOME / "app.py"
PIDFILE = HOME / "dashboard.pid"
LOGFILE = HOME / "dashboard.log"
HOST = os.environ.get("RELAY_HOST", "127.0.0.1")
PORT = os.environ.get("RELAY_PORT", "8090")

HELP = f"""использование: relay <команда>

  status                  запущен ли relay (pid, адрес, uptime)
  start                   запустить в фоне (detached, свой лог)
  stop                    остановить
  restart                 остановить и запустить заново (env подхватывается)
  logs [-f] [-n СТРОК]    показать (и следить) лог панели
  update [--check]        обновление из git (git pull) и перезапуск;
                          --check — только проверить, есть ли новые коммиты
  version                 версия панели (git-sha)

адрес панели: {HOST}:{PORT}  (переопределяется RELAY_HOST / RELAY_PORT)
лог: {LOGFILE}, pidfile: {PIDFILE}
"""


def _env_of(pid):
    try:
        with open(f"/proc/{pid}/environ", "rb") as f:
            items = f.read().split(b"\0")
        return {k.decode(): v.decode() for kv in items if b"=" in kv for k, v in [kv.split(b"=", 1)]}
    except Exception:
        return None


def find_pid():
    try:
        pid = int(PIDFILE.read_text().strip())
        os.kill(pid, 0)
        cmd = Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode("utf-8", "ignore")
        if str(APP) in cmd:
            return pid
    except Exception:
        pass
    try:
        for p in Path("/proc").iterdir():
            if not p.name.isdigit():
                continue
            try:
                cmd = (p / "cmdline").read_bytes().replace(b"\0", b" ").decode("utf-8", "ignore")
            except OSError:
                continue
            if str(APP) in cmd:
                return int(p.name)
    except OSError:
        pass
    return None


def start(env=None):
    pid = find_pid()
    if pid:
        print(f"relay уже работает: pid {pid}")
        return 0
    env = env or dict(os.environ)
    env["RELAY_HOME"] = str(HOME)
    LOGFILE.parent.mkdir(parents=True, exist_ok=True)
    with open(LOGFILE, "ab") as log:
        p = subprocess.Popen(
            [sys.executable, str(APP)],
            cwd=str(HOME), env=env,
            stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
    time.sleep(0.5)
    if p.poll() is not None:
        print(f"relay не запустился, см. {LOGFILE}", file=sys.stderr)
        return 1
    PIDFILE.write_text(str(p.pid))
    print(f"relay запущен: pid {p.pid}, http://{HOST}:{PORT}")
    return 0


def stop():
    pid = find_pid()
    if not pid:
        print("relay не запущен")
        PIDFILE.unlink(missing_ok=True)
        return 0
    os.kill(pid, signal.SIGTERM)
    for _ in range(50):
        try:
            os.kill(pid, 0)
        except OSError:
            break
        time.sleep(0.1)
    else:
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass
    PIDFILE.unlink(missing_ok=True)
    print(f"relay остановлен: pid {pid}")
    return 0


def restart():
    pid = find_pid()
    env = _env_of(pid) if pid else None
    stop()
    return start(env)


def status():
    pid = find_pid()
    if not pid:
        print("relay не запущен")
        return 1
    try:
        uptime = time.time() - os.path.getmtime(f"/proc/{pid}")
    except Exception:
        try:
            r = subprocess.run(["ps", "-o", "etimes=", "-p", str(pid)], capture_output=True, text=True, timeout=5)
            uptime = float(r.stdout.strip())
        except Exception:
            uptime = None
    uptime = f", uptime {int(uptime // 60)}м" if uptime else ""
    print(f"relay: запущен, pid {pid}{uptime}, http://{HOST}:{PORT}")
    return 0


def logs(args):
    follow = "-f" in args
    n = 40
    if "-n" in args:
        try:
            n = max(1, int(args[args.index("-n") + 1]))
        except (IndexError, ValueError):
            print("usage: relay logs [-f] [-n LINES]", file=sys.stderr)
            return 2
    if not LOGFILE.exists():
        print(f"лог пока пуст: {LOGFILE}")
        return 0
    if follow:
        return subprocess.run(["tail", "-n", str(n), "-f", str(LOGFILE)]).returncode
    return subprocess.run(["tail", "-n", str(n), str(LOGFILE)]).returncode


def update(check):
    if not (HOME / ".git").is_dir():
        print(f"{HOME} не git-репозиторий — обновление невозможно", file=sys.stderr)
        return 1
    if check:
        subprocess.run(["git", "-C", str(HOME), "fetch", "--quiet"], check=False)
        r = subprocess.run(["git", "-C", str(HOME), "rev-list", "--count", "HEAD..@{u}"],
                           capture_output=True, text=True)
        n = r.stdout.strip() if r.returncode == 0 else "?"
        print("актуально" if n == "0" else f"новых коммитов: {n}")
        return 0
    before = subprocess.run(["git", "-C", str(HOME), "rev-parse", "--short", "HEAD"],
                            capture_output=True, text=True).stdout.strip()
    p = subprocess.run(["git", "-C", str(HOME), "pull", "--ff-only"], check=False)
    if p.returncode != 0:
        print("git pull не удался — проверьте ответ выше", file=sys.stderr)
        return p.returncode
    after = subprocess.run(["git", "-C", str(HOME), "rev-parse", "--short", "HEAD"],
                           capture_output=True, text=True).stdout.strip()
    if before == after:
        print("уже актуально")
        return 0
    print(f"обновлено: {before} -> {after}")
    return restart()


def version():
    r = subprocess.run(["git", "-C", str(HOME), "rev-parse", "--short", "HEAD"],
                       capture_output=True, text=True)
    if r.returncode != 0:
        print("не git-репозиторий", file=sys.stderr)
        return 1
    print(f"relay {r.stdout.strip()}")
    return 0


COMMANDS = {
    "start": start,
    "stop": stop,
    "restart": restart,
    "status": status,
    "logs": logs,
    "update": update,
    "version": version,
}


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or argv[0] in ("help", "--help", "-h"):
        print(HELP)
        return 0
    cmd, rest = argv[0], argv[1:]
    if cmd == "update":
        return update(check="--check" in rest)
    fn = COMMANDS.get(cmd)
    if fn is None:
        print(f"relay: неизвестная команда «{cmd}»", file=sys.stderr)
        print(HELP, file=sys.stderr)
        return 2
    if cmd == "logs":
        return fn(rest)
    return fn()


if __name__ == "__main__":
    sys.exit(main())
