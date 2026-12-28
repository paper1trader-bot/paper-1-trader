#!/usr/bin/env python3
"""Paper-only multi-chain copy trading for Paper 1 (Solana + Base + BSC + Ethereum).

Watches configured public wallets via Solana RPC and EVM eth_getLogs, mirroring new buys
(and attributed large sells) into the paper book. Never signs or sends a transaction.
All RPC/API failures and wall-clock time are strictly bounded so copy trading cannot stall
the 35s scanner or the 5s exit monitor.
"""
from __future__ import annotations

import json
import os
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

WSOL = "So11111111111111111111111111111111111111112"
USDC = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
USDT = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"
DEFAULT_IGNORE = [WSOL, USDC, USDT]
DEFAULT_RPCS = [
    "https://solana-rpc.publicnode.com",
    "https://api.mainnet-beta.solana.com",
]
# Recent swaps from FOMO wallets use transaction version 1; version 0 cannot decode them.
TX_VERSION = 1

ERC20_TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
BROWSER_UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

DEFAULT_EVM_CHAINS = {
    "base": {
        "rpc_urls": ["https://base.gateway.tenderly.co", "https://base.drpc.org", "https://1rpc.io/base"],
        "ignore_tokens": [
            "0x4200000000000000000000000000000000000006",  # WETH
            "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913",  # USDC
            "0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca",  # USDbC
            "0x50c5725949a6f0c72e6c4a641f24049a917db0cb",  # DAI
            "0xfde4c96c8593536e31f229ea8f37b2ada2699bb2",  # USDT
            "0xcbb7c0000ab88b473b1f5afd9ef808440eed33bf",  # cbBTC
        ],
        "max_blocks_per_poll": 800,
        "max_chunks_per_pass": 6,
    },
    "bsc": {
        "rpc_urls": ["https://rpc-bsc.48.club", "https://bnb.gateway.tenderly.co", "https://bsc-mainnet.gateway.tatum.io"],
        "ignore_tokens": [
            "0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c",  # WBNB
            "0x55d398326f99059ff775485246999027b3197955",  # USDT
            "0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d",  # USDC
            "0xe9e7cea3dedca5984780bafc599bd69add087d56",  # BUSD
            "0xc5f0f7b66764f6ec8c8dff7ba683102295e16409",  # FDUSD
            "0x8d0d000ee44948fc98c9b98a4fa4921476f08b0d",  # USD1
        ],
        "max_blocks_per_poll": 200,
        "max_chunks_per_pass": 6,
    },
    "ethereum": {
        "rpc_urls": ["https://rpc.flashbots.net", "https://rpc.mevblocker.io", "https://eth.drpc.org"],
        "ignore_tokens": [
            "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2",  # WETH
            "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",  # USDC
            "0xdac17f958d2ee523a2206206994597c13d831ec7",  # USDT
            "0x6b175474e89094c44da98b954eedeac495271d0f",  # DAI
            "0x2260fac5e5542a773aa44fbcfedf7c193bc2c599",  # WBTC
        ],
        "max_blocks_per_poll": 100,
        "max_chunks_per_pass": 4,
    },
}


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


def _json_rpc(urls: list, method: str, params: list, timeout: float = 5.0, ua: str = "paper1-copy-trade"):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    errors = []
    for url in urls:
        req = urllib.request.Request(
            url, data=body,
            headers={"Content-Type": "application/json", "User-Agent": ua},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                data = json.loads(resp.read().decode())
        except Exception as e:
            errors.append(f"{type(e).__name__}:{str(e)[:60]}")
            continue
        if not isinstance(data, dict):
            errors.append("bad json")
            continue
        if data.get("error"):
            err = data["error"]
            msg = err.get("message") if isinstance(err, dict) else str(err)
            errors.append(str(msg)[:140])
            continue
        if "result" not in data:
            errors.append("missing result")
            continue
        return data["result"]
    raise RuntimeError("rpc failed: " + "; ".join(errors[:3]))


def rpc_call(cfg: dict, method: str, params: list, timeout: float = 5.0):
    return _json_rpc(rpc_urls(cfg), method, params, timeout=timeout, ua="paper1-copy-trade")


def evm_chain_cfg(cfg: dict, chain: str) -> dict:
    base = dict(DEFAULT_EVM_CHAINS.get(chain) or {})
    override = (copy_cfg(cfg).get("evm_chains") or {}).get(chain) or {}
    if isinstance(override, dict):
        base.update(override)
    urls = []
    if chain == "ethereum":
        env = (os.environ.get("ETH_RPC_URL") or "").strip().strip('"').strip("'")
        if env.startswith("http://") or env.startswith("https://"):
            urls.append(env)
    for u in base.get("rpc_urls") or []:
        u = str(u).strip()
        if u and u not in urls and (u.startswith("http://") or u.startswith("https://")):
            urls.append(u)
    base["rpc_urls"] = urls
    base["ignore_tokens"] = {str(a).lower() for a in (base.get("ignore_tokens") or [])}
    return base


def evm_rpc_call(cfg: dict, chain: str, method: str, params: list, timeout: float = 5.0):
    urls = evm_chain_cfg(cfg, chain).get("rpc_urls") or []
    if not urls:
        raise RuntimeError(f"no rpc_urls configured for {chain}")
    return _json_rpc(urls, method, params, timeout=timeout, ua=BROWSER_UA)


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


def _recent_hit(recent: dict, key: str, minutes: float, now: datetime) -> bool:
    ts = _parse_iso((recent or {}).get(key))
    if ts is None:
        return False
    return (now - ts).total_seconds() < minutes * 60.0


def _fetch_signatures(cfg, address, limit=1):
    res = rpc_call(cfg, "getSignaturesForAddress", [address, {"limit": int(limit)}], timeout=4.5)
    return res if isinstance(res, list) else []


def _fetch_new_signatures(cfg, address, until, max_pages=2, page_limit=50):
    collected = []
    before = None
    for _ in range(max_pages):
        opts = {"limit": page_limit}
        if until:
            opts["until"] = until
        if before:
            opts["before"] = before
        batch = rpc_call(cfg, "getSignaturesForAddress", [address, opts], timeout=4.5)
        if not isinstance(batch, list) or not batch:
            break
        collected.extend(batch)
        if len(batch) < page_limit:
            break
        before = batch[-1].get("signature")
        time.sleep(0.1)
    return collected


def _fetch_tx(cfg, sig):
    try:
        return rpc_call(cfg, "getTransaction", [sig, {
            "encoding": "jsonParsed",
            "maxSupportedTransactionVersion": TX_VERSION,
        }], timeout=5.0)
    except RuntimeError as e:
        if "version" not in str(e).lower():
            raise
        return rpc_call(cfg, "getTransaction", [sig, {
            "encoding": "jsonParsed",
            "maxSupportedTransactionVersion": 0,
        }], timeout=5.0)


def _quote_token(trader, chain: str, token_address: str):
    norm_tok = trader.norm_addr(chain, token_address)
    pairs = trader.fetch_pairs_for_tokens([norm_tok], chain=chain)
    best = trader.best_pairs_by_token(pairs, wanted={norm_tok}, chain=chain)
    pair = best.get(norm_tok)
    if not pair:
        return None
    norm = trader.normalize(pair)
    if trader.norm_addr(chain, norm.get("token_address")) != norm_tok:
        return None
    norm["chain"] = chain
    return norm


def _quote_mint(trader, mint: str):
    return _quote_token(trader, "solana", mint)


def _copy_size(trader, st, cfg):
    c = copy_cfg(cfg)
    pct = c.get("size_pct_equity")
    if pct is None:
        sizing = cfg.get("position_sizing") or {}
        std = sizing.get("standard") or {}
        pct = trader.fnum(std.get("pct_equity"), 0.15)
    else:
        pct = trader.fnum(pct, 0.15)
    equity = trader.paper_equity(st, cfg)
    size = round(pct * equity, 2)
    cash = trader.fnum(st.get("cash_usd"))
    if size > cash:
        size = round(cash, 2)
    if size <= 0:
        return None
    return size


def _copy_slot_cap(cfg: dict) -> int:
    max_open = int(cfg.get("max_open_positions") or 5)
    c = copy_cfg(cfg)
    reserve = int(c.get("reserve_scanner_slots", 2))
    if reserve < 0:
        reserve = 0
    by_reserve = max(0, max_open - reserve)
    explicit = c.get("max_copy_positions")
    if explicit is not None:
        return max(0, min(int(explicit), by_reserve))
    return by_reserve


def _solana_wallets(cfg) -> list:
    out = []
    seen = set()
    for w in copy_cfg(cfg).get("wallets") or []:
        if not isinstance(w, dict):
            continue
        if str(w.get("chain") or "solana").lower() != "solana":
            continue
        addr = str(w.get("address") or "").strip()
        if addr and addr not in seen:
            seen.add(addr)
            out.append({"label": str(w.get("label") or addr[:6]), "chain": "solana", "address": addr})
    return out


def _evm_wallets_by_chain(cfg) -> dict:
    by_chain: dict = {}
    default_chains = list((copy_cfg(cfg).get("evm_chains") or DEFAULT_EVM_CHAINS).keys())
    for w in copy_cfg(cfg).get("wallets") or []:
        if not isinstance(w, dict):
            continue
        ch = str(w.get("chain") or "solana").lower()
        addr = str(w.get("address") or "").strip().lower()
        if not (addr.startswith("0x") and len(addr) == 42):
            continue
        label = str(w.get("label") or addr[:8])
        if ch == "evm":
            chains = [str(x).lower() for x in (w.get("chains") or default_chains)]
        elif ch in ("base", "bsc", "ethereum", "eth", "bnb"):
            mapped = "ethereum" if ch == "eth" else ("bsc" if ch == "bnb" else ch)
            chains = [mapped]
        else:
            continue
        for target in chains:
            if target not in DEFAULT_EVM_CHAINS and target not in (copy_cfg(cfg).get("evm_chains") or {}):
                continue
            bucket = by_chain.setdefault(target, {})
            if addr not in bucket:
                bucket[addr] = label
    return by_chain


def _collect_solana_wallet_events(cfg, wallet, cursor, seeded: bool, deadline: float):
    address = wallet["address"]
    label = wallet["label"]
    if not seeded:
        latest = _fetch_signatures(cfg, address, limit=1)
        sig = latest[0].get("signature") if latest else ""
        return {"kind": "seed", "chain": "solana", "signature": sig or "", "label": label, "address": address}

    max_txs = int(copy_cfg(cfg).get("max_txs_per_tick") or 3)
    if max_txs < 1:
        max_txs = 3
    if cursor:
        newest_first = _fetch_new_signatures(cfg, address, cursor, max_pages=2, page_limit=40)
    else:
        newest_first = _fetch_signatures(cfg, address, limit=max_txs)
    if not newest_first:
        return {
            "kind": "events",
            "chain": "solana",
            "label": label,
            "address": address,
            "cursor_before": cursor or "",
            "advanced_to": cursor or "",
            "events": [],
            "seen": 0,
        }
    oldest_first = list(reversed(newest_first))
    batch = oldest_first[:max_txs]
    ignore = set(copy_cfg(cfg).get("ignore_mints") or DEFAULT_IGNORE)
    events = []
    advanced_to = cursor or ""
    for item in batch:
        if time.monotonic() >= deadline:
            break
        sig = item.get("signature")
        if not sig:
            continue
        if item.get("err") is not None:
            advanced_to = sig
            events.append({"sig": sig, "skipped": "errored", "signals": []})
            continue
        time.sleep(0.12)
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
        "chain": "solana",
        "label": label,
        "address": address,
        "cursor_before": cursor or "",
        "advanced_to": advanced_to,
        "events": events,
        "seen": len(newest_first),
    }


def _pad_topic_addr(addr: str) -> str:
    return "0x" + ("0" * 24) + addr.lower().removeprefix("0x")


def _unpad_topic_addr(topic: str) -> str:
    s = str(topic or "").lower().removeprefix("0x")
    return "0x" + s[-40:] if len(s) >= 40 else ""


def _parse_hex_int(val) -> int:
    if val is None:
        return 0
    if isinstance(val, int):
        return val
    s = str(val).strip()
    if not s or s == "0x":
        return 0
    try:
        return int(s, 16) if s.startswith("0x") else int(s)
    except ValueError:
        return 0


def _fetch_evm_transfer_logs(cfg, chain, from_block, to_block, topics_addrs, deadline):
    """Fetch incoming and outgoing ERC-20 Transfer logs for the watched wallets.

    If every provider rejects the range, split the window and retry so a smaller
    supported range can still cover the same blocks. Never returns a partial window.
    """
    span = to_block - from_block + 1
    try:
        in_logs = evm_rpc_call(cfg, chain, "eth_getLogs", [{
            "fromBlock": hex(from_block),
            "toBlock": hex(to_block),
            "topics": [ERC20_TRANSFER_TOPIC, None, topics_addrs],
        }], timeout=5.5) or []
        out_logs = evm_rpc_call(cfg, chain, "eth_getLogs", [{
            "fromBlock": hex(from_block),
            "toBlock": hex(to_block),
            "topics": [ERC20_TRANSFER_TOPIC, topics_addrs, None],
        }], timeout=5.5) or []
        if not isinstance(in_logs, list):
            in_logs = []
        if not isinstance(out_logs, list):
            out_logs = []
        return in_logs, out_logs
    except Exception:
        if span <= 25 or time.monotonic() >= deadline:
            raise
        mid = from_block + (span // 2) - 1
        left_in, left_out = _fetch_evm_transfer_logs(cfg, chain, from_block, mid, topics_addrs, deadline)
        right_in, right_out = _fetch_evm_transfer_logs(cfg, chain, mid + 1, to_block, topics_addrs, deadline)
        return left_in + right_in, left_out + right_out


def _collect_evm_chain_events(cfg, chain: str, wallets_map: dict, slot: dict, deadline: float):
    """Poll configured EVM wallets on one chain, walking forward in chunks until the head.

    The cursor only advances across blocks whose logs were fetched successfully.
    Unread blocks are never skipped, so a fast chain cannot fall behind and drop trades
    under normal conditions. A per-pass chunk cap and the shared deadline keep the
    scanner tick bounded; any remainder is continued on the next pass.
    """
    ccfg = evm_chain_cfg(cfg, chain)
    head = _parse_hex_int(evm_rpc_call(cfg, chain, "eth_blockNumber", [], timeout=4.5))
    if head <= 0:
        raise RuntimeError(f"{chain} invalid blockNumber")

    seeded = bool(slot.get("seeded_at") or slot.get("last_block"))
    last_block = int(slot.get("last_block") or 0)
    if not seeded or last_block <= 0:
        return {"kind": "evm_seed", "chain": chain, "last_block": head, "wallet_count": len(wallets_map)}

    if head <= last_block:
        return {
            "kind": "evm_events",
            "chain": chain,
            "cursor_before": last_block,
            "advanced_to": last_block,
            "head": head,
            "events": [],
            "chunks": 0,
        }

    chunk = int(ccfg.get("max_blocks_per_poll") or 200)
    if chunk < 1:
        chunk = 200
    max_chunks = int(ccfg.get("max_chunks_per_pass") or 6)
    if max_chunks < 1:
        max_chunks = 6

    topics_addrs = [_pad_topic_addr(a) for a in wallets_map.keys()]
    ignore = ccfg.get("ignore_tokens") or set()
    events = []
    advanced_to = last_block
    cursor = last_block + 1
    chunks_done = 0
    tx_checks = 0

    while cursor <= head and chunks_done < max_chunks:
        if time.monotonic() >= deadline:
            break
        to_block = min(head, cursor + chunk - 1)
        try:
            in_logs, out_logs = _fetch_evm_transfer_logs(
                cfg, chain, cursor, to_block, topics_addrs, deadline
            )
        except Exception as e:
            print(
                f"  [copy_trade] evm:{chain} log fetch failed {cursor}-{to_block}: "
                f"{type(e).__name__}: {e}",
                flush=True,
            )
            break

        by_tx_wallet = {}
        wallet_sent_txs = set()
        for lg in in_logs:
            topics = lg.get("topics") or []
            if len(topics) < 3:
                continue
            w = _unpad_topic_addr(topics[2])
            if w not in wallets_map:
                continue
            tok = str(lg.get("address") or "").lower()
            txh = str(lg.get("transactionHash") or "").lower()
            amt = _parse_hex_int(lg.get("data"))
            if not tok or not txh or amt <= 0:
                continue
            blk = _parse_hex_int(lg.get("blockNumber"))
            rec = by_tx_wallet.setdefault((txh, w), {"block": blk, "in": {}, "out": {}})
            rec["in"][tok] = rec["in"].get(tok, 0) + amt

        for lg in out_logs:
            topics = lg.get("topics") or []
            if len(topics) < 3:
                continue
            w = _unpad_topic_addr(topics[1])
            if w not in wallets_map:
                continue
            tok = str(lg.get("address") or "").lower()
            txh = str(lg.get("transactionHash") or "").lower()
            amt = _parse_hex_int(lg.get("data"))
            if not tok or not txh or amt <= 0:
                continue
            blk = _parse_hex_int(lg.get("blockNumber"))
            wallet_sent_txs.add((txh, w))
            rec = by_tx_wallet.setdefault((txh, w), {"block": blk, "in": {}, "out": {}})
            rec["out"][tok] = rec["out"].get(tok, 0) + amt

        for (txh, w), rec in sorted(by_tx_wallet.items(), key=lambda kv: kv[1]["block"]):
            label = wallets_map[w]
            in_map, out_map = rec["in"], rec["out"]
            signals = []
            for tok in set(in_map) | set(out_map):
                if tok in ignore:
                    continue
                inc = in_map.get(tok, 0)
                outc = out_map.get(tok, 0)
                if inc > outc:
                    verified_swap = (txh, w) in wallet_sent_txs
                    if not verified_swap and tx_checks < 4 and time.monotonic() < deadline:
                        tx_checks += 1
                        try:
                            tx_obj = evm_rpc_call(cfg, chain, "eth_getTransactionByHash", [txh], timeout=4.0) or {}
                            tx_from = str(tx_obj.get("from") or "").lower()
                            tx_val = _parse_hex_int(tx_obj.get("value"))
                            if tx_from == w or tx_val > 0:
                                verified_swap = True
                        except Exception:
                            verified_swap = False
                    if verified_swap:
                        signals.append({"mint": tok, "side": "BUY", "delta": float(inc - outc)})
                elif outc > inc:
                    signals.append({"mint": tok, "side": "SELL", "delta": -float(outc - inc)})
            if signals:
                events.append({"sig": txh, "label": label, "address": w, "signals": signals})

        advanced_to = to_block
        cursor = to_block + 1
        chunks_done += 1

    lag = max(0, head - advanced_to)
    print(
        f"  [copy_trade] evm:{chain} cursor {last_block}->{advanced_to} head={head} "
        f"lag={lag} chunks={chunks_done}",
        flush=True,
    )
    return {
        "kind": "evm_events",
        "chain": chain,
        "cursor_before": last_block,
        "advanced_to": advanced_to,
        "head": head,
        "events": events,
        "chunks": chunks_done,
    }


def _apply_signals(trader, st, cfg, chain: str, label: str, recent: dict, global_recent: dict, events: list, quotes: dict):
    c = copy_cfg(cfg)
    mirror_sells = bool(c.get("mirror_sells", True))
    cooldown_min = trader.fnum(c.get("cooldown_minutes_per_token"), 60.0)
    min_liq = trader.fnum(c.get("min_liquidity_usd"), 5000.0)
    excluded = {str(s).upper().lstrip("$") for s in cfg.get("excluded_symbols") or []}
    max_open = int(cfg.get("max_open_positions") or 5)
    copy_cap = _copy_slot_cap(cfg)
    now = datetime.now().astimezone()

    sells, buys = [], []
    for ev in events or []:
        ev_label = ev.get("label") or label
        for sig_side in ev.get("signals") or []:
            rec = dict(sig_side)
            rec["sig"] = ev.get("sig")
            rec["label"] = ev_label
            if rec.get("side") == "SELL":
                sells.append(rec)
            elif rec.get("side") == "BUY":
                buys.append(rec)
            elif rec.get("side") == "DUST_SELL":
                frac = ((rec["pre"] - rec["post"]) / rec["pre"] * 100.0) if rec.get("pre") else 0.0
                print(f"  [copy_trade] {ev_label} [{chain}] dust sell ignored {rec['mint'][:8]} ({frac:.1f}% of bag)", flush=True)

    if mirror_sells:
        for rec in sells:
            tok = trader.norm_addr(chain, rec["mint"])
            ev_label = rec["label"]
            # Attribute sells strictly to the trader who opened that copy position
            held = [
                p for p in st["open_positions"]
                if trader.pos_key(p) == (chain, tok) and p.get("copy_source") == ev_label
            ]
            if not held:
                continue
            q = quotes.get((chain, tok))
            price = trader.fnum((q or {}).get("price_usd"), 0.0)
            if price <= 0:
                print(f"  [copy_trade] {ev_label} [{chain}] sell {tok[:10]} skipped: no live quote", flush=True)
                continue
            for pos in list(held):
                trade = trader.close_position(st, pos, price, "COPY_SELL", cfg)
                trade["copy_source"] = pos.get("copy_source")
                print(
                    f"  [copy_trade] CLOSED #{pos['id']} {pos.get('symbol')} [{chain}] via COPY_SELL "
                    f"copy={pos.get('copy_source')} pnl={trader.fmt_usd(trade['pnl_usd'])} "
                    f"({trader.fmt_pct(trade['pnl_pct'])})",
                    flush=True,
                )

    for rec in buys:
        tok = trader.norm_addr(chain, rec["mint"])
        ev_label = rec["label"]
        if hasattr(trader, "is_blocked_buy_token") and trader.is_blocked_buy_token(chain, tok, cfg):
            # Buy-only block: sells above are still mirrored for any position already open.
            print(f"  [copy_trade] skip BUY {ev_label} [{chain}] {tok[:10]} blocked token (no new buys of PUMP)", flush=True)
            continue
        gkey = f"{chain}:{tok}"
        open_keys = {trader.pos_key(p) for p in st["open_positions"]}
        if (chain, tok) in open_keys:
            recent[tok] = trader.now_iso()
            global_recent[gkey] = trader.now_iso()
            print(f"  [copy_trade] skip BUY {ev_label} [{chain}] {tok[:10]} already open", flush=True)
            continue
        if _recent_hit(recent, tok, cooldown_min, now) or _recent_hit(global_recent, gkey, cooldown_min, now):
            print(f"  [copy_trade] skip BUY {ev_label} [{chain}] {tok[:10]} cooldown {cooldown_min:g}m", flush=True)
            continue
        if len(st["open_positions"]) >= max_open:
            print(f"  [copy_trade] skip BUY {ev_label} [{chain}] {tok[:10]} max_open_positions ({max_open})", flush=True)
            continue
        open_copy = sum(1 for p in st["open_positions"] if p.get("copy_source"))
        if open_copy >= copy_cap:
            print(
                f"  [copy_trade] skip BUY {ev_label} [{chain}] {tok[:10]} copy_slot_cap "
                f"({open_copy}/{copy_cap}; scanner slots reserved)",
                flush=True,
            )
            continue
        q = quotes.get((chain, tok))
        if not q:
            print(f"  [copy_trade] skip BUY {ev_label} [{chain}] {tok[:10]} no DexScreener pair", flush=True)
            continue
        sym = str(q.get("symbol") or "").upper().lstrip("$")
        if sym in excluded:
            print(f"  [copy_trade] skip BUY {ev_label} [{chain}] {sym} excluded symbol", flush=True)
            continue
        price = trader.fnum(q.get("price_usd"), 0.0)
        liq = trader.fnum(q.get("liquidity_usd"), 0.0)
        if not (price > 0) or price != price:
            print(f"  [copy_trade] skip BUY {ev_label} [{chain}] {tok[:10]} invalid price", flush=True)
            continue
        if liq < min_liq:
            print(f"  [copy_trade] skip BUY {ev_label} [{chain}] {q.get('symbol')} liquidity {liq:.0f} < {min_liq:.0f}", flush=True)
            continue
        size = _copy_size(trader, st, cfg)
        if size is None:
            print(f"  [copy_trade] skip BUY {ev_label} [{chain}] {q.get('symbol')} not enough cash", flush=True)
            continue
        pos = trader.open_position(
            st, q, cfg, size=size,
            conviction={"tier": "standard", "reasons": [f"copy trade {ev_label} ({chain})"], "target_usd": size},
        )
        pos["copy_source"] = ev_label
        pos["copy_tx"] = rec.get("sig")
        recent[tok] = trader.now_iso()
        global_recent[gkey] = trader.now_iso()
        print(
            f"  [copy_trade] OPENED #{pos['id']} {pos.get('symbol')} [{chain}] copy={ev_label} "
            f"cost={trader.fmt_usd(pos['cost_usd'])} liq={trader.fmt_big(liq)}",
            flush=True,
        )


def _apply_plan(trader, st, cfg, plan, quotes):
    cts = st.setdefault("copy_trade_state", {})
    global_recent = cts.setdefault("__global_recent__", {})
    kind = plan.get("kind")

    if kind == "seed":
        address = plan["address"]
        slot = cts.setdefault(address, {})
        if slot.get("seeded_at") or slot.get("last_signature"):
            return
        slot["last_signature"] = plan.get("signature") or ""
        slot.setdefault("recent_tokens", {})
        slot["seeded_at"] = trader.now_iso()
        slot["last_checked_at"] = trader.now_iso()
        shown = (plan.get("signature") or "empty")[:12]
        print(f"  [copy_trade] seeded {plan['label']} [solana] at {shown}...", flush=True)
        return

    if kind == "events":
        address = plan["address"]
        slot = cts.setdefault(address, {})
        if (slot.get("last_signature") or "") != (plan.get("cursor_before") or ""):
            print(f"  [copy_trade] {plan['label']} cursor changed during fetch; skipping this tick", flush=True)
            return
        recent = slot.setdefault("recent_tokens", {})
        _apply_signals(trader, st, cfg, "solana", plan["label"], recent, global_recent, plan.get("events") or [], quotes)
        if plan.get("advanced_to"):
            slot["last_signature"] = plan["advanced_to"]
        slot["recent_tokens"] = recent
        slot["last_checked_at"] = trader.now_iso()
        return

    if kind == "evm_seed":
        chain = plan["chain"]
        slot = cts.setdefault(f"evm:{chain}", {})
        if slot.get("seeded_at") or slot.get("last_block"):
            return
        slot["last_block"] = int(plan["last_block"])
        slot["seeded_at"] = trader.now_iso()
        slot["last_checked_at"] = trader.now_iso()
        print(
            f"  [copy_trade] seeded evm:{chain} ({plan.get('wallet_count', 0)} wallets) at block {slot['last_block']}",
            flush=True,
        )
        return

    if kind == "evm_events":
        chain = plan["chain"]
        slot = cts.setdefault(f"evm:{chain}", {})
        if int(slot.get("last_block") or 0) != int(plan.get("cursor_before") or 0):
            print(f"  [copy_trade] evm:{chain} cursor changed during fetch; skipping this tick", flush=True)
            return
        recent = slot.setdefault("recent_tokens", {})
        _apply_signals(trader, st, cfg, chain, f"evm:{chain}", recent, global_recent, plan.get("events") or [], quotes)
        slot["last_block"] = int(plan["advanced_to"])
        slot["recent_tokens"] = recent
        slot["last_checked_at"] = trader.now_iso()


def _tokens_needing_quotes(trader, plan) -> set:
    out = set()
    kind = plan.get("kind")
    if kind not in ("events", "evm_events"):
        return out
    chain = plan.get("chain") or "solana"
    for ev in plan.get("events") or []:
        for s in ev.get("signals") or []:
            if s.get("side") in ("BUY", "SELL"):
                out.add((chain, trader.norm_addr(chain, s["mint"])))
    return out


def run_copy_trading(trader, cfg: dict) -> None:
    """One time-bounded multi-chain copy-trade pass. Never raises."""
    try:
        if not _enabled(cfg):
            return
        c = copy_cfg(cfg)
        sol_wallets = _solana_wallets(cfg)
        evm_by_chain = _evm_wallets_by_chain(cfg)
        if not sol_wallets and not evm_by_chain:
            return

        budget_s = trader.fnum(c.get("max_pass_seconds"), 12.0)
        if budget_s < 3.0:
            budget_s = 3.0
        deadline = time.monotonic() + budget_s

        with trader.state_lock():
            st = trader.load_state(cfg)
            snap = json.loads(json.dumps(st.get("copy_trade_state") or {}))

        # Order Solana wallets oldest-checked first so none ever starves under time cap
        sol_wallets_sorted = sorted(
            sol_wallets,
            key=lambda w: str((snap.get(w["address"]) or {}).get("last_checked_at") or ""),
        )

        plans = []
        # 1. Poll Solana wallets concurrently with bounded workers & deadline
        sol_deadline = min(deadline - 2.0, time.monotonic() + budget_s * 0.65)
        workers = max(1, min(3, int(c.get("solana_workers") or 3)))
        if sol_wallets_sorted:
            with ThreadPoolExecutor(max_workers=workers) as ex:
                futs = {}
                for w in sol_wallets_sorted:
                    slot = snap.get(w["address"]) or {}
                    cursor = slot.get("last_signature")
                    seeded = bool(slot.get("seeded_at") or cursor)
                    futs[ex.submit(_collect_solana_wallet_events, cfg, w, cursor if seeded else None, seeded, sol_deadline)] = w
                for fut in as_completed(futs):
                    w = futs[fut]
                    try:
                        plans.append(fut.result())
                    except Exception as e:
                        print(f"  [copy_trade] {w['label']} [solana] rpc error: {type(e).__name__}: {e}", flush=True)

        # 2. Poll every EVM chain on every pass so fast chains (Base ~0.2s, BSC ~0.45s)
        # are checked about once per scanner tick instead of once per ~105s.
        evm_chains = sorted(evm_by_chain.keys())
        next_evm_idx = None
        if evm_chains and time.monotonic() < deadline:
            with ThreadPoolExecutor(max_workers=min(3, len(evm_chains))) as ex:
                futs = {}
                for ch in evm_chains:
                    slot = snap.get(f"evm:{ch}") or {}
                    futs[ex.submit(_collect_evm_chain_events, cfg, ch, evm_by_chain[ch], slot, deadline)] = ch
                for fut in as_completed(futs):
                    ch = futs[fut]
                    try:
                        plans.append(fut.result())
                    except Exception as e:
                        print(f"  [copy_trade] evm:{ch} rpc error: {type(e).__name__}: {e}", flush=True)

        # 3. Batch-fetch DexScreener quotes only for tokens with actual BUY/SELL signals
        quotes = {}
        needed = set()
        for plan in plans:
            needed |= _tokens_needing_quotes(trader, plan)
        for chain, tok in needed:
            if time.monotonic() >= deadline + 3.0:
                break
            try:
                quotes[(chain, tok)] = _quote_token(trader, chain, tok)
            except Exception as e:
                print(f"  [copy_trade] quote error [{chain}] {tok[:10]}: {type(e).__name__}", flush=True)
                quotes[(chain, tok)] = None

        if not plans and next_evm_idx is None:
            return
        with trader.state_lock():
            st = trader.load_state(cfg)
            cts = st.setdefault("copy_trade_state", {})
            if next_evm_idx is not None:
                cts.setdefault("__meta__", {})["evm_chain_idx"] = next_evm_idx
            for plan in plans:
                try:
                    _apply_plan(trader, st, cfg, plan, quotes)
                except Exception as e:
                    print(f"  [copy_trade] apply error {plan.get('label') or plan.get('chain')}: {type(e).__name__}: {e}", flush=True)
            trader.save_state(st)
    except Exception as e:
        print(f"  [copy_trade] error: {type(e).__name__}: {e}", flush=True)
