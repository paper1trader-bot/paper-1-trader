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
