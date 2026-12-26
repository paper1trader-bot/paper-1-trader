#!/usr/bin/env python3
"""Supervise Paper 1 isolated scanner (35s) and exit monitor (5s) in one container."""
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





# ---------------------------------------------------------------------------
# Console reporting helpers (read-only; never modify state.json or config.json)
# ---------------------------------------------------------------------------

def _num(value, default=0.0):
    try:
        if value is None:
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def _clean(text, fallback="?"):
    """Make a value safe for a single console line."""
    s = "" if text is None else str(text)
    s = " ".join(s.split())
    return s if s else fallback


def _signed_usd(x):
    x = _num(x)
    return f"$-{abs(x):.2f}" if x < 0 else f"$+{x:.2f}" if x > 0 else "$0.00"


def _signed_pct(x):
    return f"{_num(x):+.1f}%"


def read_state_safe(path):
    """Read state.json; return None on any error (e.g. concurrent write) instead of raising."""
    try:
        with open(path, "r", encoding="utf-8") as f:
            st = json.load(f)
        return st if isinstance(st, dict) else None
    except Exception:
        return None


def position_value(pos, slip):
    """Liquidation value net of simulated exit fee/slippage (same as the equity calc)."""
    return _num(pos.get("qty")) * _num(pos.get("last_price")) * (1.0 - slip)


def format_open_position(pos, slip):
    cost = _num(pos.get("cost_usd"))
    value = position_value(pos, slip)
    pct = (value - cost) / cost * 100.0 if cost else 0.0
    runner = " [50% runner]" if pos.get("partial_tp_taken") else ""
    copy = f" [copy:{_clean(pos.get('copy_source'))}]" if pos.get("copy_source") else ""
    return (f"#{_clean(pos.get('id'))} {_clean(pos.get('symbol'))} "
            f"${cost:.2f}->${value:.2f} ({_signed_pct(pct)}){runner}{copy}")


def format_positions(positions, slip):
    items = [format_open_position(p, slip) for p in (positions or []) if isinstance(p, dict)]
    return "pos=[" + "; ".join(items) + "]"


def format_heartbeat(st, slip):
    cash = _num(st.get("cash_usd"))
    opens = [p for p in (st.get("open_positions") or []) if isinstance(p, dict)]
    closed = [t for t in (st.get("closed_trades") or []) if isinstance(t, dict)]
    equity = cash + sum(position_value(p, slip) for p in opens)
    return (f"[run_paper1] alive | cash=${cash:.2f} | equity=${equity:.2f} | open={len(opens)} | "
            f"closed={len(closed)} | ticks={_clean(st.get('tick_count', 0), '0')} | {format_positions(opens, slip)}")


def format_closed_trade(t):
    pnl = _num(t.get("pnl_usd"))
    if t.get("pnl_pct") is not None:
        pct = _num(t.get("pnl_pct"))
    else:
        cost = _num(t.get("cost_usd"))
        pct = pnl / cost * 100.0 if cost else 0.0
    copy = f" | copy={_clean(t.get('copy_source'))}" if t.get("copy_source") else ""
    return (f"[run_paper1] closed | #{_clean(t.get('id'))} {_clean(t.get('symbol'))} | "
            f"{_clean(t.get('reason'), 'CLOSED')} | pnl={_signed_usd(pnl)} ({_signed_pct(pct)}){copy}")


def _closed_key(t):
    # Partial take-profit and the runner's final exit share the position id, so include time/reason.
    return (_clean(t.get("id")), _clean(t.get("closed_at"), ""), _clean(t.get("reason"), ""),
            _clean(t.get("symbol"), ""))


def format_copy_open(pos):
    return (f"[run_paper1] opened | #{_clean(pos.get('id'))} {_clean(pos.get('symbol'))} | "
            f"copy={_clean(pos.get('copy_source'))} | cost=${_num(pos.get('cost_usd')):.2f}")


def _money(v):
    if v is None:
        return "n/a"
    try:
        x = float(v)
    except (TypeError, ValueError):
        return "n/a"
    if x >= 1_000_000:
        return f"${x / 1_000_000:.2f}M"
    if x >= 1_000:
        return f"${x / 1_000:.1f}k"
    return f"${x:.0f}"


def _ratio(v):
    if v is None:
        return "n/a"
    try:
        return f"{float(v):.2f}"
    except (TypeError, ValueError):
        return "n/a"


def _age_label(h):
    if h is None:
        return "n/a"
    try:
        h = float(h)
    except (TypeError, ValueError):
        return "n/a"
    if h < 1:
        return f"{h * 60:.0f}m"
    if h < 48:
        return f"{h:.1f}h"
    return f"{h / 24:.1f}d"


def _pct_label(v):
    if v is None:
        return "n/a"
    try:
        return f"{float(v):.1f}%"
    except (TypeError, ValueError):
        return "n/a"


def format_opened_position(pos):
    """Full entry snapshot line for a newly opened paper position."""
    snap = pos.get("entry_snapshot") if isinstance(pos.get("entry_snapshot"), dict) else {}
    age = snap.get("pool_age_hours")
    if age is None:
        age = snap.get("pair_age_hours")
    dex = pos.get("dex") or snap.get("dex")
    parts = [
        f"[run_paper1] opened | #{_clean(pos.get('id'))} {_clean(pos.get('symbol'))}",
        f"mint={_clean(pos.get('token_address'))}",
        f"pair={_clean(pos.get('pair_address'))}",
        f"dex={_clean(dex, 'n/a')}",
        f"age={_age_label(age)}",
        f"mc={_money(snap.get('market_cap'))}",
        f"liq={_money(snap.get('liquidity_usd'))}",
        f"v1h={_money(snap.get('volume_1h_usd'))}",
        f"bs1h={_ratio(snap.get('buy_sell_ratio_1h'))}",
        f"bs5m={_ratio(snap.get('buy_sell_ratio_5m'))}",
        f"score={_ratio(snap.get('score'))}",
        f"cost=${_num(pos.get('cost_usd')):.2f}",
    ]
    tags = []
    if snap.get("steady_climber"):
        tags.append("steady_climber")
    elif snap.get("young_climber_setup"):
        tags.append("young_climber_setup")
    if snap.get("green_5m_ratio") is not None:
        tags.append(f"green5m={_num(snap.get('green_5m_ratio')) * 100:.0f}%")
    if snap.get("latest_5m_range_pct") is not None:
        tags.append(f"last5m_range={_pct_label(snap.get('latest_5m_range_pct'))}")
    if snap.get("candle_adj"):
        tags.append(f"candle_adj={_num(snap.get('candle_adj')):+.0f}")
    if pos.get("copy_source"):
        tags.append(f"copy={_clean(pos.get('copy_source'))}")
    line = " | ".join(parts)
    if tags:
        line += " | " + " ".join(tags)
    return line


class OpenPositionTracker:
    """Prints one [run_paper1] opened line per newly opened position.

    seed() records the positions already open (and already closed) at startup from state.json, so a
    restart/deploy never re-prints old opens such as #7 HELP. If a position opens and fully closes
    between two polls, it is still reported from closed_trades via its entry snapshot.
    """

    def __init__(self):
        self.seen = set()
        self.primed = False

    @staticmethod
    def _key(p):
        return _clean(p.get("id"))

    def seed(self, st):
        for p in (st.get("open_positions") or []):
            if isinstance(p, dict):
                self.seen.add(self._key(p))
        for t in (st.get("closed_trades") or []):
            if isinstance(t, dict):
                self.seen.add(self._key(t))
        self.primed = True

    def lines(self, st):
        if not self.primed:
            self.seed(st)
            return []
        out = []
        for p in (st.get("open_positions") or []):
            if isinstance(p, dict) and self._key(p) not in self.seen:
                self.seen.add(self._key(p))
                out.append(format_opened_position(p))
        for t in (st.get("closed_trades") or []):
            if isinstance(t, dict) and self._key(t) not in self.seen:
                self.seen.add(self._key(t))
                pseudo = dict(t)
                if not isinstance(pseudo.get("entry_snapshot"), dict):
                    pseudo["entry_snapshot"] = t.get("snapshot") if isinstance(t.get("snapshot"), dict) else {}
                out.append(format_opened_position(pseudo))
        return out


class CopyOpenTracker:
    """Prints one line when a copy-traded paper position first appears."""

    def __init__(self):
        self.seen = set()
        self.primed = False

    def _opens(self, st):
        return [p for p in (st.get("open_positions") or []) if isinstance(p, dict) and p.get("copy_source")]

    def _key(self, p):
        return (_clean(p.get("id")), _clean(p.get("opened_at"), ""), _clean(p.get("token_address"), ""))

    def lines(self, st):
        out = []
        current = self._opens(st)
        if not self.primed:
            for p in current:
                self.seen.add(self._key(p))
            self.primed = True
            return out
        for p in current:
            key = self._key(p)
            if key not in self.seen:
                self.seen.add(key)
                out.append(format_copy_open(p))
        return out


class ClosedTradeTracker:
    """Tracks which closed trades have been printed so each is logged exactly once."""

    def __init__(self, startup_recent=3):
        self.startup_recent = startup_recent
        self.seen = set()
        self.seen_order = []

    def _remember(self, key):
        if key not in self.seen:
            self.seen.add(key)
            self.seen_order.append(key)

    def _closed(self, st):
        return [t for t in (st.get("closed_trades") or []) if isinstance(t, dict)]

    def startup_lines(self, st):
        closed = self._closed(st)
        for t in closed:
            self._remember(_closed_key(t))
        recent = closed[-self.startup_recent:] if self.startup_recent > 0 else []
        lines = []
        lines.extend(format_closed_trade(t) for t in recent)
        return lines

    def new_lines(self, st):
        lines = []
        for t in self._closed(st):
            key = _closed_key(t)
            if key not in self.seen:
                self._remember(key)
                lines.append(format_closed_trade(t))
        return lines




RESET_MARKER_400K_AGE = os.path.join(BASE_DIR, ".reset_20261225_400k_age_done")


def one_time_reset_to_400_400k_age():
    """One-time paper book reset to $400.00 for the $400k market-cap and 30m-3d pool-age test.

    Same pattern as one_time_reset_to_400(): if the marker is absent, back up state.json and
    trades.jsonl, write a clean $400.00 state, replace trades.jsonl with a RESET event, then
    write the marker so later restarts never reset again. Paper only.
    """
    if os.path.exists(RESET_MARKER_400K_AGE):
        return
    state_path = os.path.join(BASE_DIR, "state.json")
    trades_path = os.path.join(BASE_DIR, "trades.jsonl")
    try:
        if os.path.exists(state_path):
            with open(state_path, "r", encoding="utf-8") as f:
                st = json.load(f)
            backup = state_path + ".pre-reset-20261225-400k-age.bak"
            if not os.path.exists(backup):
                with open(backup, "w", encoding="utf-8") as f:
                    json.dump(st, f, indent=2)
            print(f"[run_paper1] one-time 400k/age reset: previous cash=${float(st.get('cash_usd', 0) or 0):.2f}, "
                  f"open={len(st.get('open_positions') or [])}; backed up to {os.path.basename(backup)}", flush=True)
        if os.path.exists(trades_path):
            trades_backup = trades_path + ".pre-reset-20261225-400k-age.bak"
            if not os.path.exists(trades_backup):
                with open(trades_path, "rb") as src_f, open(trades_backup, "wb") as dst_f:
                    dst_f.write(src_f.read())
            print(f"[run_paper1] one-time 400k/age reset: backed up trades.jsonl to {os.path.basename(trades_backup)}", flush=True)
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
            "reset_note": "One-time reset to $400.00 on 2026-12-25 for $400k market-cap and 30m-3d pool-age test",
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
        with open(RESET_MARKER_400K_AGE, "w", encoding="utf-8") as f:
            f.write(now + "\n")
        print("[run_paper1] one-time 400k/age reset: paper book reset to $400.00 cash / $400.00 equity, 0 open", flush=True)
    except Exception as e:  # never block startup; marker not written so it retries next start
        print(f"[run_paper1] one-time 400k/age reset FAILED: {type(e).__name__}: {e}", flush=True)


def main():
    one_time_reset_to_400()
    one_time_reset_to_400_400k_age()

    procs = {
        "scanner": [sys.executable, "scanner.py", "--interval", "35"],
        "monitor": [sys.executable, "monitor.py", "--interval", "5"],
    }
    running = {}
    stop = {"flag": False}

    def handle_signal(signum, _frame):
        stop["flag"] = True
        print(f"[run_paper1] Received signal {signum}, shutting down children...", flush=True)
        for p in running.values():
            if p.poll() is None:
                p.terminate()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    def start_proc(name, cmd):
        print(f"[run_paper1] Starting {name}: {' '.join(cmd)}", flush=True)
        return subprocess.Popen(cmd, cwd=BASE_DIR)

    for name, cmd in procs.items():
        running[name] = start_proc(name, cmd)

    # Console position/PnL reporting. Read-only: never writes state.json.
    try:
        slip = float(cfg.get("simulated_fee_slippage_pct", 1.0) or 1.0) / 100.0
    except (TypeError, ValueError):
        slip = 0.01
    state_path = os.path.join(BASE_DIR, "state.json")
    closed_tracker = ClosedTradeTracker(startup_recent=3)
    open_tracker = OpenPositionTracker()
    startup_done = False

    last_status = 0.0
    while not stop["flag"]:
        for name, cmd in procs.items():
            proc = running[name]
            rc = proc.poll()
            if rc is not None:
                print(f"[run_paper1] {name} exited with code {rc}; restarting in 3s...", flush=True)
                time.sleep(3)
                if not stop["flag"]:
                    running[name] = start_proc(name, cmd)
        # Check for newly closed trades every loop (~2s) so closes show up promptly, one line each.
        st = read_state_safe(state_path)
        if st is not None:
            try:
                if not startup_done:
                    for line in closed_tracker.startup_lines(st):
                        print(line, flush=True)
                    open_tracker.seed(st)  # existing opens (e.g. #7 HELP) are never re-printed
                    startup_done = True
                else:
                    for line in open_tracker.lines(st):
                        print(line, flush=True)
                    for line in closed_tracker.new_lines(st):
                        print(line, flush=True)
            except Exception as e:
                print(f"[run_paper1] closed-trade log error: {type(e).__name__}: {e}", flush=True)
        now = time.time()
        if now - last_status >= 60:
            last_status = now
            if st is None:
                st = read_state_safe(state_path)
            if st is None:
                print("[run_paper1] alive (status read error: state.json unreadable this cycle)", flush=True)
            else:
                try:
                    print(format_heartbeat(st, slip), flush=True)
                except Exception as e:
                    print(f"[run_paper1] alive (status format error: {type(e).__name__}: {e})", flush=True)
        time.sleep(2)

    for p in running.values():
        if p.poll() is None:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
    print("[run_paper1] Shutdown complete.", flush=True)


if __name__ == "__main__":
    main()
