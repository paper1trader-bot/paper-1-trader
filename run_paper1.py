#!/usr/bin/env python3
"""Supervise Paper 1 isolated scanner (20s) and exit monitor (5s) in one container."""
import json
import os
import signal
import subprocess
import sys
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
os.chdir(BASE_DIR)

# Hard safety guard: refuse to start if live_trading is ever enabled
with open(os.path.join(BASE_DIR, "config.json"), "r", encoding="utf-8") as f:
    cfg = json.load(f)
if cfg.get("live_trading", {}).get("enabled"):
    print("[FATAL] live_trading.enabled is True — refusing to run on Paper 1 host!", flush=True)
    sys.exit(1)

RESET_MARKER = os.path.join(BASE_DIR, ".reset_20261225_400_done")
RESET_BALANCE_USD = 400.0


def enforce_paper_config():
    """Refuse to run unless this is paper-only and the configured start is $400.00."""
    cfg_path = os.path.join(BASE_DIR, "config.json")
    with open(cfg_path, "r", encoding="utf-8") as f:
        current = json.load(f)
    if current.get("live_trading", {}).get("enabled"):
        print("[FATAL] live_trading.enabled is True — refusing to run on Paper 1 host!", flush=True)
        sys.exit(1)
    try:
        start_bal = float(current.get("starting_balance_usd"))
    except (TypeError, ValueError):
        start_bal = None
    if start_bal != RESET_BALANCE_USD:
        print(
            f"[FATAL] starting_balance_usd is {current.get('starting_balance_usd')!r}, expected 400.0 — refusing to run.",
            flush=True,
        )
        sys.exit(1)
    return current


cfg = enforce_paper_config()


def one_time_reset_to_400():
    """One-time paper book reset to $400.00 (2026-12-25).

    Runs once per deployment volume: if the marker is absent, back up state.json and trades.jsonl,
    write a clean $400.00 state, replace trades.jsonl with a RESET event, then write the marker
    so later restarts never reset again. Paper only.
    """
    if os.path.exists(RESET_MARKER):
        return
    state_path = os.path.join(BASE_DIR, "state.json")
    trades_path = os.path.join(BASE_DIR, "trades.jsonl")
    try:
        if os.path.exists(state_path):
            with open(state_path, "r", encoding="utf-8") as f:
                st = json.load(f)
            backup = state_path + ".pre-reset-20261225.bak"
            if not os.path.exists(backup):
                with open(backup, "w", encoding="utf-8") as f:
                    json.dump(st, f, indent=2)
            print(f"[run_paper1] one-time reset: previous cash=${float(st.get('cash_usd', 0) or 0):.2f}, "
                  f"open={len(st.get('open_positions') or [])}; backed up to {os.path.basename(backup)}", flush=True)
        if os.path.exists(trades_path):
            trades_backup = trades_path + ".pre-reset-20261225.bak"
            if not os.path.exists(trades_backup):
                with open(trades_path, "rb") as src_f, open(trades_backup, "wb") as dst_f:
                    dst_f.write(src_f.read())
            print(f"[run_paper1] one-time reset: backed up trades.jsonl to {os.path.basename(trades_backup)}", flush=True)
        now = time.strftime("%Y-%m-%dT%H:%M:%S%z")
        fresh = {
            "starting_balance_usd": 400.0,
            "cash_usd": 400.0,
            "open_positions": [],
            "closed_trades": [],
            "created_at": now,
            "updated_at": now,
            "tick_count": 0,
            "next_position_id": 1,
            "reset_note": "One-time reset to $400.00 on 2026-12-25",
        }
        tmp = state_path + ".reset.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(fresh, f, indent=2)
        os.replace(tmp, state_path)
        reset_event = {"ts": now, "event": "RESET", "cash_usd": 400.0}
        trades_tmp = trades_path + ".reset.tmp"
        with open(trades_tmp, "w", encoding="utf-8") as f:
            f.write(json.dumps(reset_event) + "\n")
        os.replace(trades_tmp, trades_path)
        with open(RESET_MARKER, "w", encoding="utf-8") as f:
            f.write(now + "\n")
        print("[run_paper1] one-time reset: paper book reset to $400.00 cash / $400.00 equity, 0 open", flush=True)
    except Exception as e:  # never block startup; marker not written so it retries next start
        print(f"[run_paper1] one-time reset FAILED: {type(e).__name__}: {e}", flush=True)


one_time_reset_to_400()

PROCS = {
    "scanner": [sys.executable, "scanner.py", "--interval", "20"],
    "monitor": [sys.executable, "monitor.py", "--interval", "5"],
}
running = {}
stopping = False


def handle_signal(signum, _frame):
    global stopping
    stopping = True
    print(f"[run_paper1] Received signal {signum}, shutting down children...", flush=True)
    for p in running.values():
        if p.poll() is None:
            p.terminate()


signal.signal(signal.SIGTERM, handle_signal)
signal.signal(signal.SIGINT, handle_signal)


def start_proc(name, cmd):
    print(f"[run_paper1] Starting {name}: {' '.join(cmd)}", flush=True)
    return subprocess.Popen(cmd, cwd=BASE_DIR)


for name, cmd in PROCS.items():
    running[name] = start_proc(name, cmd)

last_status = 0.0
while not stopping:
    for name, cmd in PROCS.items():
        proc = running[name]
        rc = proc.poll()
        if rc is not None:
            print(f"[run_paper1] {name} exited with code {rc}; restarting in 3s...", flush=True)
            time.sleep(3)
            if not stopping:
                running[name] = start_proc(name, cmd)
    now = time.time()
    if now - last_status >= 60:
        last_status = now
        try:
            with open(os.path.join(BASE_DIR, "state.json"), "r", encoding="utf-8") as f:
                st = json.load(f)
            cash = float(st.get("cash_usd", 0) or 0)
            slip = float(cfg.get("simulated_fee_slippage_pct", 1.0) or 1.0) / 100.0
            equity = cash
            for pos in st.get("open_positions") or []:
                try:
                    equity += float(pos.get("qty") or 0) * float(pos.get("last_price") or 0) * (1.0 - slip)
                except (TypeError, ValueError):
                    continue
            print(
                f"[run_paper1] alive | cash=${cash:.2f} | equity=${equity:.2f} | open={len(st.get('open_positions', []))} | ticks={st.get('tick_count', 0)}",
                flush=True,
            )
        except Exception as e:
            print(f"[run_paper1] alive (status read error: {e})", flush=True)
    time.sleep(2)

for p in running.values():
    if p.poll() is None:
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p.kill()
print("[run_paper1] Shutdown complete.", flush=True)
