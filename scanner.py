#!/usr/bin/env python3
"""2.5-minute continuous PAPER scanner for the multi-chain (Solana + Ethereum) paper trader.

Every cycle (default 150s) it runs the exact same paper scan the 30-minute tick runs:
    python3 trader.py tick
in a fresh subprocess (no memory growth; a hung HTTP call is killed by --timeout, default 120s,
together with its whole process group). trader.py tick manages its own cross-process state lock,
holding it only briefly around state read/write (never across the discovery/security scan), so the
15s monitor.py exit watcher keeps running normally.

This daemon never opens or closes positions itself, never edits config/state, and never calls
live-tick or any live-trading command. Paper only.

  python3 scanner.py                     run forever (interval from --interval, default 150s)
  python3 scanner.py --once              run a single scan cycle and exit
  python3 scanner.py --status            print whether the scanner is running

  --mode paper|live   default paper (unchanged behaviour, scanner.pid/.log/heartbeat).
  --mode live         runs 'python3 trader.py live-tick' every cycle using separate files
                      (live_scanner.pid, live_scanner.pid.lock, live_scanner.log, live_scanner.heartbeat.json).
                      Refuses to start (exit 3) unless live trading is unlocked: config live_trading.enabled,
                      env LIVE_TRADING_ENABLED=true, and at least one chain ready.

A PID file (scanner.pid) plus an flock on scanner.pid.lock prevent duplicate daemons.
Log: scanner.log (rotated to scanner.log.1 at 5 MB). Heartbeat: scanner.heartbeat.json
"""
from __future__ import annotations

import argparse
import fcntl
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
TRADER = os.path.join(BASE_DIR, "trader.py")
STATE_PATH = os.path.join(BASE_DIR, "state.json")

LOG_PATH = os.path.join(BASE_DIR, "scanner.log")
PID_PATH = os.path.join(BASE_DIR, "scanner.pid")
PID_LOCK_PATH = os.path.join(BASE_DIR, "scanner.pid.lock")
HEARTBEAT_PATH = os.path.join(BASE_DIR, "scanner.heartbeat.json")
LOG_MAX_BYTES = 5_000_000
MODE = "paper"
TICK_CMD = "tick"


def set_mode(mode: str) -> None:
    """Select paper (default) or live file paths and tick command. Paper paths are the originals."""
    global MODE, TICK_CMD, STATE_PATH, LOG_PATH, PID_PATH, PID_LOCK_PATH, HEARTBEAT_PATH
    global TICK_RE, OPENED_RE, CLOSED_RE
    MODE = mode
    if mode == "live":
        TICK_CMD = "live-tick"
        STATE_PATH = os.path.join(BASE_DIR, "live_state.json")
        LOG_PATH = os.path.join(BASE_DIR, "live_scanner.log")
        PID_PATH = os.path.join(BASE_DIR, "live_scanner.pid")
        PID_LOCK_PATH = os.path.join(BASE_DIR, "live_scanner.pid.lock")
        HEARTBEAT_PATH = os.path.join(BASE_DIR, "live_scanner.heartbeat.json")
        TICK_RE = re.compile(r"=== LIVE TICK #(\d+) at")
        OPENED_RE = re.compile(r"^\s*BOUGHT ", re.M)
        CLOSED_RE = re.compile(r"^\s*SOLD ", re.M)
    else:
        TICK_CMD = "tick"
        STATE_PATH = os.path.join(BASE_DIR, "state.json")
        LOG_PATH = os.path.join(BASE_DIR, "scanner.log")
        PID_PATH = os.path.join(BASE_DIR, "scanner.pid")
        PID_LOCK_PATH = os.path.join(BASE_DIR, "scanner.pid.lock")
        HEARTBEAT_PATH = os.path.join(BASE_DIR, "scanner.heartbeat.json")
        TICK_RE = re.compile(r"=== TICK #(\d+) at")
        OPENED_RE = re.compile(r"^\s*OPENED #", re.M)
        CLOSED_RE = re.compile(r"^\s*CLOSED ", re.M)


def live_readiness() -> tuple:
    """(ready, reason) from live_executor.live_daemon_readiness. Read-only; never unlocks anything."""
    try:
        sys.path.insert(0, BASE_DIR)
        import trader  # noqa: F401  (loads config helpers / venv paths)
        import live_executor
        return live_executor.live_daemon_readiness(trader.load_config())
    except Exception as e:  # noqa: BLE001  fail closed
        return False, "live trading is LOCKED: readiness check failed (" + type(e).__name__ + ": " + str(e) + ")"

TICK_RE = re.compile(r"=== TICK #(\d+) at")
OPENED_RE = re.compile(r"^\s*OPENED #", re.M)
CLOSED_RE = re.compile(r"^\s*CLOSED ", re.M)


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def log(msg: str) -> None:
    try:
        if os.path.exists(LOG_PATH) and os.path.getsize(LOG_PATH) > LOG_MAX_BYTES:
            os.replace(LOG_PATH, LOG_PATH + ".1")
    except OSError:
        pass
    with open(LOG_PATH, "a") as f:
        f.write(f"{now_iso()} [pid {os.getpid()}] {msg}\n")


def atomic_write_json(path: str, obj) -> None:
    d = os.path.dirname(os.path.abspath(path))
    fd, tmp = tempfile.mkstemp(dir=d, prefix="." + os.path.basename(path) + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(obj, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def read_state() -> dict:
    try:
        with open(STATE_PATH) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def _proc_cmdline(pid: int) -> str:
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            return f.read().replace(b"\0", b" ").decode(errors="replace")
    except OSError:
        return ""


def running_pid() -> int | None:
    """PID of a live scanner, or None. Verifies the process is really scanner.py (PID reuse safe)."""
    try:
        with open(PID_PATH) as f:
            pid = int(f.read().strip())
    except (OSError, ValueError):
        return None
    if pid <= 0:
        return None
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return None
    except PermissionError:
        pass
    cmd = _proc_cmdline(pid)
    if cmd and "scanner.py" not in cmd:
        return None
    return pid


HEARTBEAT_INTERVAL_S = None  # set by main() so the heartbeat records the configured cycle interval
_STOP = False


def heartbeat(cycle: int, status: str, detail: dict | None = None) -> None:
    try:
        atomic_write_json(HEARTBEAT_PATH, {"pid": os.getpid(), "cycle": cycle, "at": now_iso(),
                                           "status": status,
                                           **({"interval_s": HEARTBEAT_INTERVAL_S} if HEARTBEAT_INTERVAL_S else {}),
                                           **(detail or {})})
    except OSError:
        pass


def _kill_group(proc: subprocess.Popen) -> None:
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        try:
            proc.kill()
        except ProcessLookupError:
            pass


def run_cycle(cycle: int, timeout: float) -> dict:
    """Run one 'trader.py tick' in a subprocess. Returns a summary dict; never raises for tick errors."""
    before = read_state()
    closed_before = len(before.get("closed_trades") or [])
    t0 = time.monotonic()
    proc = subprocess.Popen([sys.executable, TRADER, TICK_CMD], cwd=BASE_DIR,
                            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, start_new_session=True)
    timed_out = False
    out = ""
    while True:
        try:
            out, _ = proc.communicate(timeout=1.0)
            break
        except subprocess.TimeoutExpired:
            if _STOP:
                _kill_group(proc)
                out, _ = proc.communicate()
                break
            if time.monotonic() - t0 > timeout:
                timed_out = True
                _kill_group(proc)
                out, _ = proc.communicate()
                break
    dur = time.monotonic() - t0
    after = read_state()
    closed_after = len(after.get("closed_trades") or [])
    m = TICK_RE.search(out or "")
    tick_no = int(m.group(1)) if m else after.get("tick_count")
    opened = len(OPENED_RE.findall(out or ""))
    closed_lines = len(CLOSED_RE.findall(out or ""))
    closed = max(closed_lines, closed_after - closed_before, 0)
    res = {
        "duration_s": round(dur, 2),
        "tick_count": tick_no,
        "opened": opened,
        "closed": closed,
        "open_positions": len(after.get("open_positions") or []),
        "cash_usd": round(float(after.get("cash_usd") or 0.0), 2),
        "returncode": proc.returncode,
    }
    if _STOP and proc.returncode not in (0,):
        res["status"] = "stopped"
    elif timed_out:
        res["status"] = "error"
        res["error"] = f"trader.py {TICK_CMD} timed out after {timeout:g}s and was killed"
    elif proc.returncode != 0:
        tail = " | ".join((out or "").strip().splitlines()[-3:])[:500]
        res["status"] = "error"
        res["error"] = f"trader.py {TICK_CMD} exit {proc.returncode}: {tail}"
    else:
        res["status"] = "ok"
    res["events"] = [ln.strip() for ln in (out or "").splitlines()
                     if ln.strip().startswith(("OPENED #", "CLOSED ") if MODE == "paper"
                                              else ("BOUGHT ", "SOLD ", "SKIPPED ", "BLOCKED ", "KILL SWITCH"))]
    return res


def log_summary(cycle: int, res: dict) -> None:
    base = (f"cycle {cycle}: {res['status']} in {res['duration_s']:.1f}s | tick #{res.get('tick_count')} | "
            f"opened {res['opened']}, closed {res['closed']} | open now {res['open_positions']}, "
            f"cash ${res['cash_usd']:.2f}")
    if res.get("error"):
        base += f" | error: {res['error']}"
    log(base)
    for ev in res.get("events") or []:
        log(f"cycle {cycle}:   {ev}")


def _handle_stop(signum, frame):
    global _STOP
    _STOP = True


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="150s continuous paper scanner (runs trader.py tick)")
    ap.add_argument("--interval", type=float, default=150.0)
    ap.add_argument("--timeout", type=float, default=120.0, help="max seconds for one trader.py tick")
    ap.add_argument("--once", action="store_true", help="run one scan cycle and exit")
    ap.add_argument("--status", action="store_true", help="show scanner status")
    ap.add_argument("--mode", choices=("paper", "live"), default="paper",
                    help="paper (default) or live (locked unless live trading is explicitly enabled)")
    args = ap.parse_args(argv)
    set_mode(args.mode)

    if args.mode == "live":
        ready, why = live_readiness()
        if args.status:
            pid = running_pid()
            hb = None
            try:
                with open(HEARTBEAT_PATH) as f:
                    hb = json.load(f)
            except (OSError, ValueError):
                pass
            print(f"live scanner: {'RUNNING pid ' + str(pid) if pid else 'STOPPED'}"
                  + (" | live trading ready" if ready else " | " + why)
                  + (f" | last cycle {hb.get('cycle')} at {hb.get('at')} ({hb.get('status')})" if hb else ""))
            return 0 if pid else 1
        if not ready:
            print("REFUSED: live scanner not started: " + why + ". The paper scanner is unaffected.", file=sys.stderr)
            return 3

    if args.status:
        pid = running_pid()
        hb = None
        try:
            with open(HEARTBEAT_PATH) as f:
                hb = json.load(f)
        except (OSError, ValueError):
            pass
        print(f"paper scanner: {'RUNNING pid ' + str(pid) if pid else 'NOT running'}"
              + (f" | last cycle {hb.get('cycle')} at {hb.get('at')} ({hb.get('status')})"
                 f" | tick #{hb.get('tick_count')} | interval {hb.get('interval_s')}s" if hb else ""))
        return 0 if pid else 1

    if args.once:
        try:
            res = run_cycle(0, float(args.timeout))
            log_summary(0, res)
            return 0 if res["status"] == "ok" else 1
        except Exception as e:  # noqa: BLE001
            log(f"cycle 0: ERROR {type(e).__name__}: {e}")
            return 1

    # single-instance guard
    lock_fd = os.open(PID_LOCK_PATH, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print(f"scanner already running (pid {running_pid()}); not starting a duplicate.", file=sys.stderr)
        return 1
    other = running_pid()
    if other and other != os.getpid():
        print(f"scanner already running (pid {other}); not starting a duplicate.", file=sys.stderr)
        return 1
    with open(PID_PATH, "w") as f:
        f.write(str(os.getpid()))

    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    interval = max(5.0, float(args.interval))
    timeout = max(10.0, float(args.timeout))
    global HEARTBEAT_INTERVAL_S
    HEARTBEAT_INTERVAL_S = interval
    if MODE == "live":
        log(f"START live scanner interval {interval:g}s, tick timeout {timeout:g}s "
            f"(each cycle runs 'trader.py live-tick')")
    else:
        log(f"START paper scanner interval {interval:g}s, tick timeout {timeout:g}s "
            f"(paper only; each cycle runs 'trader.py tick'; live-tick is never called)")
    cycle = 0
    try:
        while not _STOP:
            cycle += 1
            t0 = time.monotonic()
            try:
                res = run_cycle(cycle, timeout)
                log_summary(cycle, res)
                detail = {k: res.get(k) for k in ("duration_s", "tick_count", "opened", "closed",
                                                  "open_positions", "cash_usd", "returncode")}
                if res.get("error"):
                    detail["error"] = res["error"]
                if res["status"] != "stopped":
                    heartbeat(cycle, "ok" if res["status"] == "ok" else "error", detail)
            except Exception as e:  # noqa: BLE001  keep the daemon alive on transient errors
                log(f"cycle {cycle}: ERROR {type(e).__name__}: {e}")
                heartbeat(cycle, "error", {"duration_s": round(time.monotonic() - t0, 2),
                                           "error": f"{type(e).__name__}: {e}"})
            elapsed = time.monotonic() - t0
            sleep_for = max(5.0, interval - elapsed)
            end = time.monotonic() + sleep_for
            while not _STOP:
                remaining = end - time.monotonic()
                if remaining <= 0:
                    break
                time.sleep(min(1.0, remaining))
    finally:
        log("STOP " + MODE + " scanner")
        try:
            if running_pid() == os.getpid():
                os.unlink(PID_PATH)
        except OSError:
            pass
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)
    return 0


if __name__ == "__main__":
    sys.exit(main())
