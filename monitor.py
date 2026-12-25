#!/usr/bin/env python3
"""15-second PAPER exit watcher for the multi-chain (Solana + Ethereum) paper trader.

Every cycle (default 15s) it re-prices open paper positions from DexScreener and applies the exact same
exit rules as the 15-minute tick (trader.refresh_positions, which re-prices positions per chain via
DexScreener /tokens/v1/{chain}: stop-loss, take-profit, trailing stop,
breakeven floor, stale volume, stale time), holding trader's cross-process state lock while it loads,
updates and atomically saves state.json. It never opens positions and never touches live trading.

  python3 monitor.py                 run forever (interval from --interval, default 15s)
  python3 monitor.py --once          run a single cycle and exit
  python3 monitor.py --status        print whether the watcher is running

A PID file (monitor.pid) plus an flock on monitor.pid.lock prevent duplicate daemons.
Log: monitor.log

  --mode paper|live   default paper (unchanged behaviour, monitor.pid/.log/heartbeat).
  --mode live         runs live exit checks only (live_executor.cmd_live_exit_watch: re-prices open LIVE
                      positions in live_state.json and applies the shared exit rules; never opens positions)
                      using separate files (live_monitor.pid, live_monitor.pid.lock, live_monitor.log,
                      live_monitor.heartbeat.json). Refuses to start (exit 3) unless live trading is unlocked:
                      config live_trading.enabled, env LIVE_TRADING_ENABLED=true, and at least one chain ready.
"""
from __future__ import annotations

import argparse
import fcntl
import json
import os
import signal
import sys
import time
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE_DIR)
import trader  # noqa: E402

MODE = "paper"

LOG_PATH = os.path.join(BASE_DIR, "monitor.log")
PID_PATH = os.path.join(BASE_DIR, "monitor.pid")
PID_LOCK_PATH = os.path.join(BASE_DIR, "monitor.pid.lock")
HEARTBEAT_PATH = os.path.join(BASE_DIR, "monitor.heartbeat.json")
LOG_MAX_BYTES = 5_000_000


def set_mode(mode: str) -> None:
    """Select paper (default) or live file paths. Paper paths are the originals."""
    global MODE, LOG_PATH, PID_PATH, PID_LOCK_PATH, HEARTBEAT_PATH
    MODE = mode
    prefix = "live_monitor" if mode == "live" else "monitor"
    LOG_PATH = os.path.join(BASE_DIR, prefix + ".log")
    PID_PATH = os.path.join(BASE_DIR, prefix + ".pid")
    PID_LOCK_PATH = os.path.join(BASE_DIR, prefix + ".pid.lock")
    HEARTBEAT_PATH = os.path.join(BASE_DIR, prefix + ".heartbeat.json")


def _live_executor():
    import live_executor
    return live_executor


def live_readiness(cfg: dict | None = None) -> tuple:
    """(ready, reason) from live_executor.live_daemon_readiness. Read-only; never unlocks anything."""
    try:
        le = _live_executor()
        return le.live_daemon_readiness(cfg if cfg is not None else trader.load_config())
    except Exception as e:  # noqa: BLE001  fail closed
        return False, "live trading is LOCKED: readiness check failed (" + type(e).__name__ + ": " + str(e) + ")"


def run_live_cycle(cfg: dict, cycle: int) -> dict:
    """One live exit-only pass. Never opens positions. Returns a summary dict."""
    le = _live_executor()
    ready, why = le.live_daemon_readiness(cfg)
    if not ready:
        log(f"cycle {cycle}: REFUSED {why}")
        return {"open": None, "closed": [], "refused": True, "error": why}
    import io
    import contextlib
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rc = le.cmd_live_exit_watch(cfg, None, trader)
    out = buf.getvalue()
    closed = [ln.strip() for ln in out.splitlines() if ln.strip().startswith("SOLD ")]
    n_open = None
    try:
        with open(le.LIVE_STATE_PATH) as f:
            n_open = len(json.load(f).get("open_positions") or [])
    except (OSError, ValueError):
        pass
    for ln in out.splitlines():
        if ln.strip().startswith(("SOLD ", "[warn]", "REFUSED")):
            log(f"cycle {cycle}:   {ln.strip()}")
    log(f"cycle {cycle}: live exit check {'ok' if rc == 0 else 'exit ' + str(rc)}; closed {len(closed)}; "
        f"open live positions {n_open}")
    return {"open": n_open, "closed": closed, "refused": rc == 3, "returncode": rc}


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


def _proc_cmdline(pid: int) -> str:
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            return f.read().replace(b"\0", b" ").decode(errors="replace")
    except OSError:
        return ""


def running_pid() -> int | None:
    """PID of a live watcher, or None. Verifies the process is really monitor.py (PID reuse safe)."""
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
    if cmd and "monitor.py" not in cmd:
        return None
    return pid


HEARTBEAT_INTERVAL_S = None  # set by main() so the heartbeat records the configured cycle interval


def heartbeat(cycle: int, status: str, detail: dict | None = None) -> None:
    try:
        trader.atomic_write_json(HEARTBEAT_PATH, {"pid": os.getpid(), "cycle": cycle, "at": now_iso(),
                                                  "status": status,
                                                  **({"interval_s": HEARTBEAT_INTERVAL_S} if HEARTBEAT_INTERVAL_S else {}),
                                                  **(detail or {})})
    except OSError:
        pass


def run_cycle(cfg: dict, cycle: int) -> dict:
    """One watcher pass. Returns a summary dict. Never raises for expected data errors."""
    st_ro = trader.read_state_readonly()
    n_open = len((st_ro or {}).get("open_positions") or [])
    if n_open == 0:
        log(f"cycle {cycle}: 0 open positions, skipping DexScreener call")
        return {"open": 0, "closed": [], "skipped": True}
    with trader.state_lock(timeout=120.0):
        st = trader.load_state(cfg)
        n_open = len(st["open_positions"])
        if n_open == 0:
            log(f"cycle {cycle}: 0 open positions (closed meanwhile), skipping DexScreener call")
            return {"open": 0, "closed": [], "skipped": True}
        closed, warnings = trader.refresh_positions(st, cfg)
        trader.save_state(st)
        equity = st["cash_usd"] + sum(trader.position_value(p, cfg) for p in st["open_positions"])
        cash = st["cash_usd"]
        n_after = len(st["open_positions"])
    for w in warnings:
        log(f"cycle {cycle}: [warn] {w}")
    for t in closed:
        trader_note = ""
        log(f"cycle {cycle}: CLOSED #{t['id']} {t['symbol']} via {t['reason']} @ {trader.fmt_price(t['exit_market_price'])} "
            f"PnL {trader.fmt_usd(t['pnl_usd'])} ({trader.fmt_pct(t['pnl_pct'])}){trader_note}")
    chains = {}
    for p in st["open_positions"]:
        ch = trader.record_chain(p)
        chains[ch] = chains.get(ch, 0) + 1
    log(f"cycle {cycle}: checked {n_open} open position(s) {chains or ''}, closed {len(closed)}; "
        f"open now {n_after}, cash {trader.fmt_usd(cash)}, equity {trader.fmt_usd(equity)}")
    return {"open": n_after, "closed": closed, "skipped": False, "equity": equity}



IDLE_INTERVAL_S = 20.0


def next_sleep_interval(interval: float) -> float:
    """Paper idle backoff: sleep longer when state.json has no open positions.

    Fail safe: if state.json cannot be read, or the book is not a list, keep the
    configured interval. Live mode always keeps the configured interval.
    """
    if MODE != "paper":
        return interval
    try:
        with open(trader.STATE_PATH) as f:
            st = json.load(f)
        positions = st.get("open_positions")
        if not isinstance(positions, list):
            return interval
        if len(positions) == 0:
            return max(interval, IDLE_INTERVAL_S)
        return interval
    except Exception:  # noqa: BLE001  unreadable state must not slow an active book
        return interval


_STOP = False


def _handle_stop(signum, frame):
    global _STOP
    _STOP = True


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="15s paper exit watcher")
    ap.add_argument("--interval", type=float, default=15.0)
    ap.add_argument("--once", action="store_true", help="run one cycle and exit")
    ap.add_argument("--status", action="store_true", help="show watcher status")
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
            print(f"live exit watcher: {'RUNNING pid ' + str(pid) if pid else 'STOPPED'}"
                  + (" | live trading ready" if ready else " | " + why)
                  + (f" | last cycle {hb.get('cycle')} at {hb.get('at')} ({hb.get('status')})" if hb else ""))
            return 0 if pid else 1
        if not ready:
            print("REFUSED: live exit watcher not started: " + why + ". The paper watcher is unaffected.",
                  file=sys.stderr)
            return 3

    if args.status:
        pid = running_pid()
        hb = None
        try:
            with open(HEARTBEAT_PATH) as f:
                hb = json.load(f)
        except (OSError, ValueError):
            pass
        print(f"exit watcher: {'RUNNING pid ' + str(pid) if pid else 'NOT running'}"
              + (f" | last cycle {hb.get('cycle')} at {hb.get('at')} ({hb.get('status')})" if hb else ""))
        return 0 if pid else 1

    cfg = trader.load_config()
    if args.once:
        try:
            (run_live_cycle if MODE == "live" else run_cycle)(cfg, 0)
            return 0
        except Exception as e:  # noqa: BLE001
            log(f"cycle 0: ERROR {type(e).__name__}: {e}")
            return 1

    # single-instance guard
    lock_fd = os.open(PID_LOCK_PATH, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print(f"monitor already running (pid {running_pid()}); not starting a duplicate.", file=sys.stderr)
        return 1
    other = running_pid()
    if other and other != os.getpid():
        print(f"monitor already running (pid {other}); not starting a duplicate.", file=sys.stderr)
        return 1
    with open(PID_PATH, "w") as f:
        f.write(str(os.getpid()))

    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    interval = max(5.0, float(args.interval))
    global HEARTBEAT_INTERVAL_S
    HEARTBEAT_INTERVAL_S = interval
    if MODE == "live":
        log(f"START live exit watcher interval {interval:g}s (exits only; live_executor exit management; never opens)")
    else:
        log(f"START exit watcher interval {interval:g}s (paper only; exits use trader.refresh_positions under state lock)")
    cycle = 0
    try:
        while not _STOP:
            cycle += 1
            t0 = time.monotonic()
            try:
                cfg = trader.load_config()
                res = (run_live_cycle if MODE == "live" else run_cycle)(cfg, cycle)
                if res.get("refused"):
                    heartbeat(cycle, "refused", {"error": res.get("error") or "live trading locked"})
                    log("STOP live exit watcher: live trading is locked")
                    break
                heartbeat(cycle, "ok", {"open_positions": res.get("open"), "closed": len(res.get("closed") or [])})
            except Exception as e:  # noqa: BLE001  keep the daemon alive on transient errors
                log(f"cycle {cycle}: ERROR {type(e).__name__}: {e}")
                heartbeat(cycle, "error", {"error": f"{type(e).__name__}: {e}"})
            sleep_for = next_sleep_interval(interval)
            while not _STOP and time.monotonic() - t0 < sleep_for:
                time.sleep(min(1.0, sleep_for - (time.monotonic() - t0)))
    finally:
        log("STOP " + ("live " if MODE == "live" else "") + "exit watcher")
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
