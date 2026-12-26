#!/usr/bin/env python3
"""Paper-only Solana copy trading for Paper 1.

Watches configured public wallets via Solana RPC and mirrors new buys (and large sells)
into the paper book. Never signs or sends a transaction. RPC failures are contained so a
bad endpoint cannot crash the scanner tick.
"""
from __future__ import annotations

import json
import os
import time
import urllib.request
from datetime import datetime, timezone

WSOL = "So11111111111111111111111111111111111111112"
USDC = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
USDT = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"
DEFAULT_IGNORE = [WSOL, USDC, USDT]
DEFAULT_RPCS = [
    "https://solana-rpc.publicnode.com",
    "https://api.mainnet-beta.solana.com",
]
# Recent swaps from this wallet are transaction version 1; version 0 cannot decode them.
TX_VERSION = 1


def copy_cfg(cfg: dict) -> dict:
    raw = cfg.get("copy_trading") or {}
    return raw if isinstance(raw, dict) else {}


def _enabled(cfg: dict) -> bool:
    c = copy_cfg(cfg)
    return bool(c.get("enabled")) and str(c.get("mode") or "alongside") == "alongside"


def rpc_urls(cfg: dict) -> list:
    urls = []
    env = (os.environ.get("SOLANA_RPC_URL") or "").strip().strip('"').strip("'")
    if env.startswith("http://") or env.startswith("https://"):
        urls.append(env)
    configured = copy_cfg(cfg).get("rpc_urls") or DEFAULT_RPCS
    for u in list(configured) + DEFAULT_RPCS:
        u = str(u).strip()
        if u and u not in urls and (u.startswith("http://") or u.startswith("https://")):
            urls.append(u)
    return urls


def rpc_call(cfg: dict, method: str, params: list, timeout: float = 8.0):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    errors = []
    for url in rpc_urls(cfg):
        req = urllib.request.Request(
            url, data=body,
            headers={"Content-Type": "application/json", "User-Agent": "paper1-copy-trade"},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                data = json.loads(resp.read().decode())
        except Exception as e:
            errors.append(type(e).__name__)
            continue
        if not isinstance(data, dict):
            errors.append("bad json")
            continue
        if data.get("error"):
            err = data["error"]
            msg = err.get("message") if isinstance(err, dict) else str(err)
            errors.append(str(msg)[:180])
            continue
        if "result" not in data:
            errors.append("missing result")
            continue
        return data["result"]
    raise RuntimeError("rpc failed: " + "; ".join(errors[:4]))


def _ui_amount(bal: dict) -> float:
    u = (bal or {}).get("uiTokenAmount") or {}
    if u.get("uiAmount") is not None:
        try:
            return float(u["uiAmount"])
        except (TypeError, ValueError):
            pass
    s = u.get("uiAmountString")
    if s not in (None, ""):
        try:
            return float(s)
        except (TypeError, ValueError):
            pass
    try:
        raw = float(u.get("amount") or 0)
        dec = int(u.get("decimals") or 0)
        return raw / (10 ** dec)
    except (TypeError, ValueError, ZeroDivisionError):
        return 0.0


def token_deltas(tx: dict, owner: str, ignore_mints: set) -> list:
    meta = (tx or {}).get("meta") or {}
    pre, post = {}, {}
    for b in meta.get("preTokenBalances") or []:
        if b.get("owner") == owner and b.get("mint"):
            pre[b["mint"]] = pre.get(b["mint"], 0.0) + _ui_amount(b)
    for b in meta.get("postTokenBalances") or []:
        if b.get("owner") == owner and b.get("mint"):
            post[b["mint"]] = post.get(b["mint"], 0.0) + _ui_amount(b)
    out = []
    for mint in set(pre) | set(post):
        if mint in ignore_mints:
            continue
        a = pre.get(mint, 0.0)
        b = post.get(mint, 0.0)
        delta = b - a
        if abs(delta) <= 1e-12:
            continue
        if delta > 0:
            side = "BUY"
        elif b <= a * 0.5:
            side = "SELL"
        else:
            side = "DUST_SELL"
        out.append({"mint": mint, "pre": a, "post": b, "delta": delta, "side": side})
    return out


def _parse_iso(ts):
    if not ts:
        return None
    try:
        s = str(ts)
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return None


def _recent_hit(recent: dict, mint: str, minutes: float, now: datetime) -> bool:
    ts = _parse_iso((recent or {}).get(mint))
    if ts is None:
        return False
    return (now - ts).total_seconds() < minutes * 60.0


def _fetch_signatures(cfg, address, limit=1):
    res = rpc_call(cfg, "getSignaturesForAddress", [address, {"limit": int(limit)}])
    return res if isinstance(res, list) else []


def _fetch_new_signatures(cfg, address, until, max_pages=4, page_limit=100):
    collected = []
    before = None
    for _ in range(max_pages):
        opts = {"limit": page_limit}
        if until:
            opts["until"] = until
        if before:
            opts["before"] = before
        batch = rpc_call(cfg, "getSignaturesForAddress", [address, opts])
        if not isinstance(batch, list) or not batch:
            break
        collected.extend(batch)
        if len(batch) < page_limit:
            break
        before = batch[-1].get("signature")
        time.sleep(0.15)
    return collected


def _fetch_tx(cfg, sig):
    try:
        return rpc_call(cfg, "getTransaction", [sig, {
            "encoding": "jsonParsed",
            "maxSupportedTransactionVersion": TX_VERSION,
        }])
    except RuntimeError as e:
        if "version" not in str(e).lower():
            raise
        return rpc_call(cfg, "getTransaction", [sig, {
            "encoding": "jsonParsed",
            "maxSupportedTransactionVersion": 0,
        }])


def _quote_mint(trader, mint: str):
    pairs = trader.fetch_pairs_for_tokens([mint], chain="solana")
    best = trader.best_pairs_by_token(pairs, wanted={mint}, chain="solana")
    pair = best.get(mint)
    if not pair:
        return None
    base = (pair.get("baseToken") or {}).get("address")
    if base != mint:
        return None
    return trader.normalize(pair)


def _standard_size(trader, st, cfg):
    sizing = cfg.get("position_sizing") or {}
    std = sizing.get("standard") or {}
    pct = trader.fnum(std.get("pct_equity"), 0.15)
    equity = trader.paper_equity(st, cfg)
    size = round(pct * equity, 2)
    cash = trader.fnum(st.get("cash_usd"))
    if size > cash:
        size = round(cash, 2)
    if size <= 0:
        return None
    return size


def _wallets(cfg) -> list:
    out = []
    for w in copy_cfg(cfg).get("wallets") or []:
        if not isinstance(w, dict):
            continue
        if str(w.get("chain") or "solana").lower() != "solana":
            continue
        addr = str(w.get("address") or "").strip()
        if addr:
            out.append({"label": str(w.get("label") or addr[:6]), "address": addr})
    return out


def _collect_wallet_events(cfg, wallet, cursor):
    address = wallet["address"]
    label = wallet["label"]
    if cursor is None:
        latest = _fetch_signatures(cfg, address, limit=1)
        sig = latest[0].get("signature") if latest else ""
        return {"kind": "seed", "signature": sig or "", "label": label, "address": address}

    max_txs = int(copy_cfg(cfg).get("max_txs_per_tick") or 5)
    if max_txs < 1:
        max_txs = 5
    newest_first = _fetch_new_signatures(cfg, address, cursor)
    oldest_first = list(reversed(newest_first))
    batch = oldest_first[:max_txs]
    ignore = set(copy_cfg(cfg).get("ignore_mints") or DEFAULT_IGNORE)
    events = []
    advanced_to = cursor
    for item in batch:
        sig = item.get("signature")
        if not sig:
            continue
        if item.get("err") is not None:
            advanced_to = sig
            events.append({"sig": sig, "skipped": "errored", "signals": []})
            continue
        time.sleep(0.2)
        tx = _fetch_tx(cfg, sig)
        if not tx:
            break
        meta = tx.get("meta") or {}
        if meta.get("err") is not None:
            advanced_to = sig
            events.append({"sig": sig, "skipped": "meta_err", "signals": []})
            continue
        advanced_to = sig
        events.append({"sig": sig, "signals": token_deltas(tx, address, ignore)})
    return {
        "kind": "events",
        "label": label,
        "address": address,
        "cursor_before": cursor,
        "advanced_to": advanced_to,
        "events": events,
        "seen": len(newest_first),
    }


def _apply_events(trader, st, cfg, plan, quotes):
    c = copy_cfg(cfg)
    label = plan["label"]
    address = plan["address"]
    cts = st.setdefault("copy_trade_state", {})
    slot = cts.setdefault(address, {})
    if plan["kind"] == "seed":
        if slot.get("last_signature"):
            return
        slot["last_signature"] = plan.get("signature") or ""
        slot.setdefault("recent_tokens", {})
        slot["seeded_at"] = trader.now_iso()
        shown = (plan.get("signature") or "")[:12]
        print(f"  [copy_trade] seeded {label} at {shown}...", flush=True)
        return

    if slot.get("last_signature") != plan.get("cursor_before"):
        print(f"  [copy_trade] {label} cursor changed during fetch; skipping this tick", flush=True)
        return

    recent = slot.setdefault("recent_tokens", {})
    mirror_sells = bool(c.get("mirror_sells", True))
    cooldown_min = trader.fnum(c.get("cooldown_minutes_per_token"), 60.0)
    min_liq = trader.fnum(c.get("min_liquidity_usd"), 5000.0)
    excluded = {str(s).upper().lstrip("$") for s in cfg.get("excluded_symbols") or []}
    now = datetime.now().astimezone()

    sells, buys = [], []
    for ev in plan.get("events") or []:
        for sig_side in ev.get("signals") or []:
            rec = dict(sig_side)
            rec["sig"] = ev.get("sig")
            if rec.get("side") == "SELL":
                sells.append(rec)
            elif rec.get("side") == "BUY":
                buys.append(rec)
            elif rec.get("side") == "DUST_SELL":
                frac = ((rec["pre"] - rec["post"]) / rec["pre"] * 100.0) if rec.get("pre") else 0.0
                print(f"  [copy_trade] {label} dust sell ignored {rec['mint'][:8]} ({frac:.1f}% of bag)", flush=True)

    if mirror_sells:
        for rec in sells:
            mint = rec["mint"]
            held = [p for p in st["open_positions"] if p.get("token_address") == mint and p.get("copy_source")]
            if not held:
                print(f"  [copy_trade] {label} sell {mint[:8]} but no copy position open", flush=True)
                continue
            q = quotes.get(mint)
            price = trader.fnum((q or {}).get("price_usd"), 0.0)
            if price <= 0:
                print(f"  [copy_trade] {label} sell {mint[:8]} skipped: no live quote", flush=True)
                continue
            for pos in list(held):
                trade = trader.close_position(st, pos, price, "COPY_SELL", cfg)
                if pos.get("copy_source"):
                    trade["copy_source"] = pos.get("copy_source")
                print(
                    f"  [copy_trade] CLOSED #{pos['id']} {pos.get('symbol')} via COPY_SELL "
                    f"copy={pos.get('copy_source')} pnl={trader.fmt_usd(trade['pnl_usd'])} "
                    f"({trader.fmt_pct(trade['pnl_pct'])})",
                    flush=True,
                )

    for rec in buys:
        mint = rec["mint"]
        open_mints = {p.get("token_address") for p in st["open_positions"]}
        if mint in open_mints:
            recent[mint] = trader.now_iso()
            print(f"  [copy_trade] skip BUY {mint[:8]} already open", flush=True)
            continue
        if _recent_hit(recent, mint, cooldown_min, now):
            print(f"  [copy_trade] skip BUY {mint[:8]} cooldown {cooldown_min:g}m", flush=True)
            continue
        if len(st["open_positions"]) >= int(cfg.get("max_open_positions") or 5):
            print(f"  [copy_trade] skip BUY {mint[:8]} max_open_positions", flush=True)
            continue
        q = quotes.get(mint)
        if not q:
            print(f"  [copy_trade] skip BUY {mint[:8]} no DexScreener pair", flush=True)
            continue
        sym = str(q.get("symbol") or "").upper().lstrip("$")
        if sym in excluded:
            print(f"  [copy_trade] skip BUY {sym} excluded symbol", flush=True)
            continue
        price = trader.fnum(q.get("price_usd"), 0.0)
        liq = trader.fnum(q.get("liquidity_usd"), 0.0)
        if not (price > 0) or price != price:
            print(f"  [copy_trade] skip BUY {mint[:8]} invalid price", flush=True)
            continue
        if liq < min_liq:
            print(f"  [copy_trade] skip BUY {q.get('symbol')} liquidity {liq:.0f} < {min_liq:.0f}", flush=True)
            continue
        size = _standard_size(trader, st, cfg)
        if size is None:
            print(f"  [copy_trade] skip BUY {q.get('symbol')} not enough cash", flush=True)
            continue
        pos = trader.open_position(
            st, q, cfg, size=size,
            conviction={"tier": "standard", "reasons": [f"copy trade {label}"], "target_usd": size},
        )
        pos["copy_source"] = label
        pos["copy_tx"] = rec.get("sig")
        recent[mint] = trader.now_iso()
        print(
            f"  [copy_trade] OPENED #{pos['id']} {pos.get('symbol')} copy={label} "
            f"cost={trader.fmt_usd(pos['cost_usd'])} liq={trader.fmt_big(liq)}",
            flush=True,
        )

    if plan.get("advanced_to"):
        slot["last_signature"] = plan["advanced_to"]
    slot["recent_tokens"] = recent


def _mints_needing_quotes(plan) -> set:
    mints = set()
    if plan.get("kind") != "events":
        return mints
    for ev in plan.get("events") or []:
        for s in ev.get("signals") or []:
            if s.get("side") in ("BUY", "SELL"):
                mints.add(s["mint"])
    return mints


def run_copy_trading(trader, cfg: dict) -> None:
    """One copy-trade pass. Never raises."""
    try:
        if not _enabled(cfg):
            return
        wallets = _wallets(cfg)
        if not wallets:
            return
        with trader.state_lock():
            st = trader.load_state(cfg)
            snap = json.loads(json.dumps(st.get("copy_trade_state") or {}))
        plans = []
        for w in wallets:
            slot = snap.get(w["address"]) or {}
            cursor = slot.get("last_signature")
            seeded = bool(slot.get("seeded_at") or cursor)
            try:
                plans.append(_collect_wallet_events(cfg, w, cursor if seeded else None))
            except Exception as e:
                print(f"  [copy_trade] {w['label']} rpc error: {type(e).__name__}: {e}", flush=True)
        quotes = {}
        for plan in plans:
            for mint in _mints_needing_quotes(plan):
                if mint in quotes:
                    continue
                try:
                    quotes[mint] = _quote_mint(trader, mint)
                except Exception as e:
                    print(f"  [copy_trade] quote error {mint[:8]}: {type(e).__name__}", flush=True)
                    quotes[mint] = None
        if not plans:
            return
        with trader.state_lock():
            st = trader.load_state(cfg)
            for plan in plans:
                try:
                    _apply_events(trader, st, cfg, plan, quotes)
                except Exception as e:
                    print(f"  [copy_trade] apply error {plan.get('label')}: {type(e).__name__}: {e}", flush=True)
            trader.save_state(st)
    except Exception as e:
        print(f"  [copy_trade] error: {type(e).__name__}: {e}", flush=True)
