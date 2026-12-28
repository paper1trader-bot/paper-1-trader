#!/usr/bin/env python3
"""Solana memecoin PAPER trader using live public DexScreener data.

No real orders are ever placed and no wallet is used. Python 3 stdlib only.

Subcommands:
  scan    discover live Solana candidates, score and rank them
  tick    manage open paper positions (TP / SL / trailing stop), open new ones
  status  live mark-to-market of the paper portfolio
  report  read-only live-readiness scorecard
  reset   reset state.json to the starting balance
  update-x-buzz / x-buzz-status   refresh / inspect the file-backed X buzz cache used by scan and tick
  live-check / live-tick / live-status   live Jupiter execution layer (locked by default; see live_executor.py)
"""
from __future__ import annotations

import argparse
import contextlib
import copy
import fcntl
import json
import math
import os
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE_DIR, "config.json")
STATE_PATH = os.path.join(BASE_DIR, "state.json")
TRADES_PATH = os.path.join(BASE_DIR, "trades.jsonl")

API = "https://api.dexscreener.com"
DISCOVERY_TOKEN_ENDPOINTS = [
    "/token-boosts/top/v1",
    "/token-boosts/latest/v1",
    "/token-profiles/latest/v1",
    "/community-takeovers/latest/v1",
]
CHAIN = "solana"
USER_AGENT = "solana-paper-trader/1.0 (paper-trading; stdlib urllib)"


# --------------------------------------------------------------------------- utils
def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def fnum(x, default=0.0) -> float:
    try:
        if x is None:
            return default
        v = float(x)
        return v if math.isfinite(v) else default
    except (TypeError, ValueError):
        return default


def fmt_usd(v, digits=2) -> str:
    sign = "-" if v < 0 else ""
    return f"{sign}${abs(v):,.{digits}f}"


def fmt_price(p) -> str:
    if p is None:
        return "n/a"
    if p >= 1:
        return f"${p:,.4f}"
    return f"${p:.10f}".rstrip("0")


def fmt_big(v) -> str:
    if v >= 1_000_000:
        return f"${v / 1_000_000:.2f}M"
    if v >= 1_000:
        return f"${v / 1_000:.1f}K"
    return f"${v:.0f}"


def fmt_pct(v) -> str:
    return "n/a" if v is None else f"{v:+.2f}%"


class ApiError(Exception):
    pass


def http_get_json(url: str, retries: int = 3, timeout: float = 20.0):
    last = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            last = e
            if e.code == 429 or e.code >= 500:
                time.sleep(1.5 * (attempt + 1))
                continue
            break
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, OSError) as e:
            last = e
            time.sleep(1.0 * (attempt + 1))
    raise ApiError(f"GET {url} failed: {last}")


# --------------------------------------------------------------------------- config / state
DEFAULT_CONFIG = {
    "starting_balance_usd": 100.0,
    "position_size_usd": 10.0,
    "max_open_positions": 5,
    "min_liquidity_usd": 25000,
    "min_volume_24h_usd": 50000,
    "min_volume_1h_usd": 5000,
    "min_price_change_1h_pct": 3.0,
    "max_price_change_1h_pct": 40.0,
    "max_price_change_24h_pct": 500.0,
    "min_buy_sell_ratio_1h": 1.15,
    "take_profit_pct": 35.0,
    "stop_loss_pct": -15.0,
    "trailing_stop_activation_pct": 15.0,
    "trailing_stop_pct": 12.0,
    "simulated_fee_slippage_pct": 1.0,
    "excluded_symbols": ["SOL", "WSOL", "USDC", "USDT", "WBTC", "WETH", "JLP", "MSOL",
                         "JITOSOL", "BNSOL", "USDS", "PYUSD", "EURC", "FDUSD", "DAI"],
    "discovery_search_queries": [],
    "discovery_use_trending_metas": False,
    "use_geckoterminal_trending": True,
    "geckoterminal_trending_pages": 3,
    "use_geckoterminal_new_pools": True,
    "geckoterminal_new_pools_pages": 2,
    "scan_top_n": 15,
    "early_trending": {},
}


def load_config() -> dict:
    cfg = dict(DEFAULT_CONFIG)
    if os.path.exists(CONFIG_PATH):
        with open(CONFIG_PATH) as f:
            cfg.update(json.load(f))
    cfg["excluded_symbols"] = [s.upper() for s in cfg.get("excluded_symbols", [])]
    return cfg


def fresh_state(cfg: dict) -> dict:
    return {
        "starting_balance_usd": cfg["starting_balance_usd"],
        "cash_usd": cfg["starting_balance_usd"],
        "open_positions": [],
        "closed_trades": [],
        "created_at": now_iso(),
        "updated_at": now_iso(),
        "tick_count": 0,
        "next_position_id": 1,
    }


def load_state(cfg: dict) -> dict:
    if not os.path.exists(STATE_PATH):
        st = fresh_state(cfg)
        save_state(st)
        return st
    with open(STATE_PATH) as f:
        st = json.load(f)
    st.setdefault("open_positions", [])
    st.setdefault("closed_trades", [])
    st.setdefault("tick_count", 0)
    st.setdefault("next_position_id", len(st["open_positions"]) + len(st["closed_trades"]) + 1)
    return st


def atomic_write_json(path: str, obj) -> None:
    """Write JSON to a temp file in the same directory, fsync, then atomically rename over path."""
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


def save_state(st: dict) -> None:
    st["updated_at"] = now_iso()
    atomic_write_json(STATE_PATH, st)


# --------------------------------------------------------------------------- cross-process state locking
class StateLockTimeout(Exception):
    pass


_LOCK_DEPTH: dict = {}   # lock path -> [fd, depth] held by THIS process (re-entrant)


def state_lock_path(state_path: str | None = None) -> str:
    sp = os.path.abspath(state_path or STATE_PATH)
    return os.path.join(os.path.dirname(sp), "." + os.path.basename(sp) + ".lock")


@contextlib.contextmanager
def file_lock(lock_path: str, timeout: float = 180.0):
    """Exclusive cross-process lock (fcntl.flock) on a dedicated lock file, re-entrant within a process.

    Every read-modify-write of state.json (tick, status, reset, the 60s exit watcher) runs inside this,
    so concurrent processes serialize instead of overwriting each other's updates.
    """
    key = os.path.abspath(lock_path)
    held = _LOCK_DEPTH.get(key)
    if held is not None:
        held[1] += 1
        try:
            yield
        finally:
            held[1] -= 1
        return
    fd = os.open(key, os.O_RDWR | os.O_CREAT, 0o644)
    deadline = time.monotonic() + timeout
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise StateLockTimeout(f"timed out after {timeout:.0f}s waiting for state lock {key}")
                time.sleep(0.05)
        _LOCK_DEPTH[key] = [fd, 1]
        try:
            yield
        finally:
            _LOCK_DEPTH.pop(key, None)
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def state_lock(timeout: float = 180.0):
    return file_lock(state_lock_path(), timeout)


_LOG_SUSPENDED = False   # tick entry planning logs OPEN only once the entry is merged into saved state


def log_event(event: dict) -> None:
    if _LOG_SUSPENDED:
        return
    event = {"ts": now_iso(), **event}
    with open(TRADES_PATH, "a") as f:
        f.write(json.dumps(event) + "\n")


# --------------------------------------------------------------------------- market data

# --------------------------------------------------------------------------- multi-chain helpers
CHAIN_TAGS = {"solana": "SOL", "ethereum": "ETH", "base": "BASE", "bsc": "BSC"}
SUPPORTED_CHAINS = ("solana", "ethereum", "base", "bsc")
EVM_CHAINS = ("ethereum", "base", "bsc")


def enabled_chains(cfg: dict) -> list:
    chains = [str(c).lower() for c in (cfg.get("chains") or ["solana"])]
    chains = [c for c in chains if c in SUPPORTED_CHAINS]
    return chains or ["solana"]


def record_chain(rec: dict | None) -> str:
    """Chain of a position / closed trade / candidate. Records without 'chain' are Solana (backward compatible)."""
    ch = (rec or {}).get("chain")
    if ch:
        ch = str(ch).lower()
        if ch == "eth":
            return "ethereum"
        if ch == "bnb":
            return "bsc"
        return ch
    url = (rec or {}).get("url") or ""
    if isinstance(url, str):
        for c in EVM_CHAINS:
            if f"/{c}/" in url:
                return c
    tok = str((rec or {}).get("token_address") or "")
    if tok.startswith("0x") and len(tok) == 42:
        return "ethereum"
    return "solana"


def norm_addr(chain: str, addr) -> str | None:
    """EVM addresses are case-insensitive -> lowercase. Solana base58 is case-sensitive -> unchanged."""
    if addr is None or addr == "":
        return None
    a = str(addr)
    return a.lower() if chain in EVM_CHAINS else a


def chain_tag(chain: str) -> str:
    return "[" + CHAIN_TAGS.get(chain, chain.upper()[:3]) + "]"


def pos_key(rec: dict) -> tuple:
    ch = record_chain(rec)
    return ch, norm_addr(ch, rec.get("token_address"))


def dex_pair_url(chain: str, pair_address) -> str:
    return f"https://dexscreener.com/{chain}/{pair_address}"


# --------------------------------------------------------------------------- Ethereum discovery
GECKO_ETH = "https://api.geckoterminal.com/api/v2/networks/eth"
ETH_ZERO = "0x0000000000000000000000000000000000000000"

ETHEREUM_EXCLUDED_SYMBOLS_DEFAULT = [
    # stablecoins
    "USDC", "USDT", "DAI", "USDE", "USDS", "PYUSD", "FRAX", "TUSD", "FDUSD", "GUSD", "LUSD", "CRVUSD", "GHO",
    "EURC", "SUSDE", "SUSDS", "RLUSD", "USDG", "USD0", "USD1", "USDD", "BUSD", "USDP", "FRAXUSD", "FRXUSD", "AUSD",
    "USYC", "USDM", "EURS", "EURT", "PYUSD0", "DEUSD", "USDX", "USDA", "USDL", "LISUSD", "MKUSD", "DOLA", "ALUSD",
    # wrapped ETH / BTC
    "WETH", "ETH", "WBTC", "CBBTC", "TBTC", "LBTC", "EBTC", "SOLVBTC", "FBTC", "BTCB", "RENBTC", "HBTC",
    # ETH LSTs / LRTs
    "STETH", "WSTETH", "RETH", "CBETH", "WEETH", "EETH", "RSETH", "EZETH", "METH", "OSETH", "SWETH", "SFRXETH",
    "FRXETH", "ANKRETH", "PUFETH", "ETHX", "OETH", "WOETH", "RSETH", "PZETH", "UNIETH", "LSETH", "WBETH", "TETH",
]

# Verified Ethereum mainnet contract addresses (lowercase).
ETHEREUM_EXCLUDED_ADDRESSES_DEFAULT = [
    ETH_ZERO,
    # stablecoins
    "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",  # USDC
    "0xdac17f958d2ee523a2206206994597c13d831ec7",  # USDT
    "0x6b175474e89094c44da98b954eedeac495271d0f",  # DAI
    "0x4c9edd5852cd905f086c759e8383e09bff1e68b3",  # USDe
    "0xdc035d45d973e3ec169d2276ddab16f1e407384f",  # USDS
    "0x6c3ea9036406852006290770bedfcaba0e23a0e8",  # PYUSD
    "0x853d955acef822db058eb8505911ed77f175b99e",  # FRAX
    "0x0000000000085d4780b73119b644ae5ecd22b376",  # TUSD
    "0xc5f0f7b66764f6ec8c8dff7ba683102295e16409",  # FDUSD
    "0x056fd409e1d7a124bd7017459dfea2f387b6d5cd",  # GUSD
    "0x5f98805a4e8be255a32880fdec7f6728c6568ba0",  # LUSD
    "0xf939e0a03fb07f59a73314e73794be0e57ac1b4e",  # crvUSD
    "0x40d16fc0246ad3160ccc09b8d0d3a2cd28ae6c2f",  # GHO
    "0x1abaea1f7c830bd89acc67ec4af516284b1bc33c",  # EURC
    "0x9d39a5de30e57443bff2a8307a4256c8797a3497",  # sUSDe
    "0xa3931d71877c0e7a3148cb7eb4463524fec27fbd",  # sUSDS
    "0x8292bb45bf1ee4d140127049757c2e0ff06317ed",  # RLUSD
    "0xe343167631d89b6ffc58b88d6b7fb0228795491d",  # USDG
    "0x73a15fed60bf67631dc6cd7bc5b6e8da8190acf5",  # USD0
    "0x8d0d000ee44948fc98c9b98a4fa4921476f08b0d",  # USD1
    "0x00000000efe302beaa2b3e6e1b18d08d69a9012a",  # AUSD
    "0xcacd6fd266af91b8aed52accc382b4e165586e29",  # frxUSD
    "0x4fabb145d64652a948d72533023f6e7a623c7c53",  # BUSD
    "0x8e870d67f660d95d5be530380d0ec0bd388289e1",  # USDP
    "0xd5f7838f5c461feff7fe49ea5ebaf7728bb0adfa".replace("d5f7838f5c461feff7fe49ea5ebaf7728bb0adfa", "d5f7838f5c461feff7fe49ea5ebaf7728bb0adfa"),
    # wrapped ETH / BTC
    "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2",  # WETH
    "0x2260fac5e5542a773aa44fbcfedf7c193bc2c599",  # WBTC
    "0xcbb7c0000ab88b473b1f5afd9ef808440eed33bf",  # cbBTC
    "0x18084fba666a33d37592fa2633fd49a74dd93a88",  # tBTC
    "0x8236a87084f8b84306f72007f36f2618a5634494",  # LBTC
    "0x657e8c867d8b37dcc18fa4caead9c45eb088c642",  # eBTC
    # LSTs / LRTs
    "0xae7ab96520de3a18e5e111b5eaab095312d7fe84",  # stETH
    "0x7f39c581f595b53c5cb19bd0b3f8da6c935e2ca0",  # wstETH
    "0xae78736cd615f374d3085123a210448e74fc6393",  # rETH
    "0xbe9895146f7af43049ca1c1ae358b0541ea49704",  # cbETH
    "0xcd5fe23c85820f7b72d0926fc9b05b43e359b7ee",  # weETH
    "0x35fa164735182de50811e8e2e824cfb9b6118ac2",  # eETH
    "0xa1290d69c65a6fe4df752f95823fae25cb99e5a7",  # rsETH
    "0xbf5495efe5db9ce00f80364c8b423567e58d2110",  # ezETH
    "0xd5f7838f5c461feff7fe49ea5ebaf7728bb0adfa",  # mETH
    "0xf1c9acdc66974dfb6decb12aa385b9cd01190e38",  # osETH
    "0xf951e335afb289353dc249e82926178eac7ded78",  # swETH
    "0xac3e018457b222d93114458476f3e3416abbe38f",  # sfrxETH
    "0x5e8422345238f34275888049021821e8e08caa1f",  # frxETH
    "0xa35b1b31ce002fbf2058d22f30f95d405200a15b",  # ETHx
    "0xfae103dc9cf190ed75350761e95403b7b8afa6c0",  # rswETH
    "0xd9a442856c234a39a81a089c06451ebaa4306a72",  # pufETH
]


def ethereum_excluded_addresses(cfg: dict) -> set:
    extra = cfg.get("ethereum_excluded_addresses")
    base = ETHEREUM_EXCLUDED_ADDRESSES_DEFAULT if extra is None else list(ETHEREUM_EXCLUDED_ADDRESSES_DEFAULT) + list(extra)
    return {str(a).lower() for a in base}


def ethereum_excluded_symbols(cfg: dict) -> set:
    extra = cfg.get("ethereum_excluded_symbols")
    base = ETHEREUM_EXCLUDED_SYMBOLS_DEFAULT if extra is None else list(ETHEREUM_EXCLUDED_SYMBOLS_DEFAULT) + list(extra)
    return {str(s).upper().lstrip("$") for s in base}


def is_eth_address(a) -> bool:
    a = str(a or "")
    return len(a) == 42 and a.startswith("0x") and all(ch in "0123456789abcdefABCDEF" for ch in a[2:])


def geckoterminal_eth_pool_tokens(data, majors: set | None = None) -> list:
    """Lowercased traded-token addresses from a GeckoTerminal eth pools response (quote token when base is a major)."""
    majors = ethereum_excluded_addresses({}) if majors is None else majors
    out = []
    pools = (data or {}).get("data") if isinstance(data, dict) else None
    if not isinstance(pools, list):
        return out
    for pool in pools:
        if not isinstance(pool, dict):
            continue
        rel = pool.get("relationships") or {}
        ids = {}
        for side in ("base_token", "quote_token"):
            tid = ((rel.get(side) or {}).get("data") or {}).get("id") or ""
            addr = tid[len("eth_"):] if isinstance(tid, str) and tid.startswith("eth_") else None
            ids[side] = addr.lower() if is_eth_address(addr) else None
        base, quote = ids["base_token"], ids["quote_token"]
        pick = base
        if (base is None or base in majors) and quote and quote not in majors:
            pick = quote
        if pick and pick != ETH_ZERO:
            out.append(pick)
    return out


def discover_ethereum_token_addresses(cfg: dict, verbose=True):
    """Collect Ethereum token addresses (lowercased) from DexScreener + GeckoTerminal eth feeds.

    Returns (addresses, tags). Every feed degrades gracefully; failures never raise.
    """
    addrs: list = []
    tags: dict = {}
    sources: dict = {}
    timeout = float(cfg.get("ethereum_discovery_timeout_seconds", 8.0))

    def add(a, label):
        if not is_eth_address(a):
            return False
        a = a.lower()
        if a == ETH_ZERO:
            return False
        new = a not in tags
        if new:
            addrs.append(a)
        tags.setdefault(a, set()).add(label)
        return new

    for ep in DISCOVERY_TOKEN_ENDPOINTS:
        try:
            data = http_get_json(API + ep, retries=2, timeout=timeout)
        except Exception as e:
            print(f"  [warn] eth discovery {ep}: {e}", file=sys.stderr)
            continue
        if isinstance(data, dict):
            data = data.get("pairs") or data.get("data") or []
        n = 0
        label = "ds_boost" if "boosts" in ep else ("ds_profile" if "profiles" in ep else "ds_takeover")
        for item in data if isinstance(data, list) else []:
            if isinstance(item, dict) and item.get("chainId") == "ethereum":
                _funnel_add("raw_feed_items", 1)
                n += 1 if add(item.get("tokenAddress"), label) else 0
        sources[ep.strip("/")] = n

    for q in cfg.get("ethereum_discovery_search_queries") or []:
        try:
            data = http_get_json(f"{API}/latest/dex/search?q={urllib.parse.quote(q)}", retries=2, timeout=timeout)
        except Exception as e:
            print(f"  [warn] eth search '{q}': {e}", file=sys.stderr)
            continue
        n = 0
        for pr in (data or {}).get("pairs") or [] if isinstance(data, dict) else []:
            if pr.get("chainId") == "ethereum":
                base = (pr.get("baseToken") or {}).get("address")
                quote = (pr.get("quoteToken") or {}).get("address")
                majors = ethereum_excluded_addresses(cfg)
                pick = base
                if str(base or "").lower() in majors and quote:
                    pick = quote
                _funnel_add("raw_feed_items", 1)
                n += 1 if add(pick, "ds_search") else 0
        sources[f"search:{q}"] = n

    gt_feeds = []
    if cfg.get("use_geckoterminal_trending", True):
        gt_feeds += [(f"/trending_pools?page={pg}&duration=24h", "gt_trending")
                     for pg in range(1, int(cfg.get("ethereum_geckoterminal_trending_pages", cfg.get("geckoterminal_trending_pages", 3))) + 1)]
        if cfg.get("use_geckoterminal_trending_1h", True):
            gt_feeds += [(f"/trending_pools?page={pg}&duration=1h", "gt_trending")
                         for pg in range(1, int(cfg.get("ethereum_geckoterminal_trending_1h_pages", cfg.get("geckoterminal_trending_1h_pages", 2))) + 1)]
    if cfg.get("use_geckoterminal_volume_pools", True):
        gt_feeds += [(f"/pools?sort=h24_volume_usd_desc&page={pg}", "gt_volume")
                     for pg in range(1, int(cfg.get("ethereum_geckoterminal_volume_pools_pages", cfg.get("geckoterminal_volume_pools_pages", 3))) + 1)]
    if cfg.get("use_geckoterminal_tx_pools", True):
        gt_feeds += [(f"/pools?sort=h24_tx_count_desc&page={pg}", "gt_volume")
                     for pg in range(1, int(cfg.get("ethereum_geckoterminal_tx_pools_pages", cfg.get("geckoterminal_tx_pools_pages", 2))) + 1)]
    if cfg.get("use_geckoterminal_new_pools", True):
        gt_feeds += [(f"/new_pools?page={pg}", "gt_new")
                     for pg in range(1, int(cfg.get("ethereum_geckoterminal_new_pools_pages", cfg.get("geckoterminal_new_pools_pages", 2))) + 1)]
    gt_timeout = float(cfg.get("geckoterminal_timeout_seconds", 8.0))
    majors = ethereum_excluded_addresses(cfg)
    gt_counts: dict = {}
    for path, label in gt_feeds:
        try:
            data = http_get_json(GECKO_ETH + path, retries=2, timeout=gt_timeout)
        except Exception as e:
            print(f"  [warn] eth geckoterminal {path}: {e}", file=sys.stderr)
            time.sleep(0.5)
            continue
        n = 0
        _remember_gecko_pool_created(data, "ethereum")
        for a in geckoterminal_eth_pool_tokens(data, majors):
            _funnel_add("raw_feed_items", 1)
            if a in majors:
                continue
            n += 1 if add(a, label) else 0
        gt_counts[label] = gt_counts.get(label, 0) + n
        time.sleep(0.4)
    for label, n in gt_counts.items():
        sources[f"geckoterminal:{label[3:]}(new)"] = n
    if verbose:
        print(f"Discovery [ETH]: {len(addrs)} unique Ethereum token addresses ("
              + ", ".join(f"{k}={v}" for k, v in sources.items()) + ")")
    return addrs, tags


GECKO = "https://api.geckoterminal.com/api/v2/networks/solana"


QUOTE_MAJOR_MINTS = {
    "So11111111111111111111111111111111111111112",   # wSOL
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",  # USDC
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",  # USDT
}


def quote_major_mints(cfg: dict) -> set:
    return set(QUOTE_MAJOR_MINTS) | set(cfg.get("excluded_mints") or [])


def excluded_mint_set(cfg: dict) -> set:
    return set(cfg.get("excluded_mints") or [])


# Tokens Paper 1 must never BUY again (scanner entries and copy-trade buys). Matched by exact address only,
# never by symbol, so other coins named PUMP and pump.fun launches (mints ending in "pump") are unaffected.
# Buy-only on purpose: exits (stop/trailing/time/low-volume) and mirrored copy sells of an already-open
# position still run normally. Do NOT put these in copy_trading.ignore_mints: that list drops sells too.
DEFAULT_BLOCKED_BUY_TOKENS = [
    "pumpCmXqMfrsAkQ5r49WcJnRayYRqmXz6ae8H7H9Dfn",  # PUMP (Pump.fun token), Solana; CoinGecko lists it on Solana only
]


def blocked_buy_token_set(cfg: dict) -> set:
    raw = cfg.get("blocked_buy_tokens")
    items = DEFAULT_BLOCKED_BUY_TOKENS if raw is None else list(DEFAULT_BLOCKED_BUY_TOKENS) + list(raw or [])
    out = set()
    for a in items:
        if isinstance(a, dict):
            a = a.get("address")
        a = str(a or "").strip()
        if a:
            out.add(a.lower() if a.startswith("0x") else a)
    return out


def is_blocked_buy_token(chain: str, addr, cfg: dict) -> bool:
    if not addr:
        return False
    a = str(addr)
    if chain in EVM_CHAINS or a.startswith("0x"):
        a = a.lower()
    return a in blocked_buy_token_set(cfg)


def geckoterminal_pool_tokens(data, quote_majors: set | None = None) -> list:
    """Token mints represented by a GeckoTerminal pools response.

    Normally the traded token is the pool's base token. When the base is SOL/USDC/USDT and the quote is
    something else, the quote token is the traded one. Returns mints in response order (may contain dups).
    """
    quote_majors = QUOTE_MAJOR_MINTS if quote_majors is None else quote_majors
    out = []
    pools = (data or {}).get("data") if isinstance(data, dict) else None
    if not isinstance(pools, list):
        return out
    for pool in pools:
        if not isinstance(pool, dict):
            continue
        rel = pool.get("relationships") or {}
        ids = {}
        for side in ("base_token", "quote_token"):
            tid = ((rel.get(side) or {}).get("data") or {}).get("id") or ""
            ids[side] = tid[len("solana_"):] if isinstance(tid, str) and tid.startswith("solana_") else None
        base, quote = ids["base_token"], ids["quote_token"]
        pick = base
        if base in quote_majors and quote and quote not in quote_majors:
            pick = quote
        if pick:
            out.append(pick)
    return out


def discover_token_addresses(cfg: dict, verbose=True):
    """Collect candidate Solana token addresses from DexScreener + GeckoTerminal discovery feeds.

    Returns (addresses, tags) where tags[address] is a set of feed labels the token appeared in.
    """
    addrs: list = []
    tags: dict = {}
    sources: dict = {}

    def add(a, label):
        if not a:
            return
        if a not in addrs:
            addrs.append(a)
        tags.setdefault(a, set()).add(label)

    # --- DexScreener token feeds (boosts, profiles, community takeovers)
    for ep in DISCOVERY_TOKEN_ENDPOINTS:
        try:
            data = http_get_json(API + ep)
        except ApiError as e:
            print(f"  [warn] discovery {ep}: {e}", file=sys.stderr)
            continue
        if isinstance(data, dict):
            data = data.get("pairs") or data.get("data") or []
        n = 0
        label = "ds_boost" if "boosts" in ep else ("ds_profile" if "profiles" in ep else "ds_takeover")
        for item in data:
            if item.get("chainId") == CHAIN:
                _funnel_add("raw_feed_items", 1)
                add(item.get("tokenAddress"), label)
                n += 1
        sources[ep.strip("/")] = n

    # --- DexScreener search
    for q in cfg.get("discovery_search_queries") or []:
        try:
            data = http_get_json(f"{API}/latest/dex/search?q={urllib.parse.quote(q)}")
        except ApiError as e:
            print(f"  [warn] search '{q}': {e}", file=sys.stderr)
            continue
        n = 0
        for pr in (data or {}).get("pairs") or []:
            if pr.get("chainId") == CHAIN:
                _funnel_add("raw_feed_items", 1)
                add((pr.get("baseToken") or {}).get("address"), "ds_search")
                n += 1
        sources[f"search:{q}"] = n

    # --- DexScreener trending categories (metas)
    if cfg.get("discovery_use_trending_metas"):
        try:
            metas = http_get_json(f"{API}/metas/trending/v1")
        except ApiError as e:
            metas = []
            print(f"  [warn] metas/trending: {e}", file=sys.stderr)
        n_meta = 0
        for m in metas if isinstance(metas, list) else []:
            slug = m.get("slug")
            if not slug:
                continue
            try:
                data = http_get_json(f"{API}/metas/meta/v1/{urllib.parse.quote(slug)}")
            except ApiError as e:
                print(f"  [warn] meta '{slug}': {e}", file=sys.stderr)
                continue
            for pr in (data or {}).get("pairs") or []:
                if pr.get("chainId") == CHAIN:
                    _funnel_add("raw_feed_items", 1)
                    before = len(addrs)
                    add((pr.get("baseToken") or {}).get("address"), "ds_meta")
                    n_meta += len(addrs) - before
        sources["trending-metas(new)"] = n_meta

    # --- GeckoTerminal pools (public, no API key): trending (24h + 1h), new, top 24h volume, top 24h tx count.
    # Each feed degrades gracefully (short timeout, few retries); one failing/rate-limited feed never blocks the rest.
    gt_feeds = []
    if cfg.get("use_geckoterminal_trending", True):
        pages = int(cfg.get("geckoterminal_trending_pages", 3))
        gt_feeds += [(f"/trending_pools?page={pg}&duration=24h", "gt_trending") for pg in range(1, pages + 1)]
        if cfg.get("use_geckoterminal_trending_1h", True):
            pages1 = int(cfg.get("geckoterminal_trending_1h_pages", 2))
            gt_feeds += [(f"/trending_pools?page={pg}&duration=1h", "gt_trending") for pg in range(1, pages1 + 1)]
    if cfg.get("use_geckoterminal_volume_pools", True):
        pages = int(cfg.get("geckoterminal_volume_pools_pages", 3))
        # GeckoTerminal only allows sort=h24_volume_usd_desc or h24_tx_count_desc (h1_volume_usd_desc -> HTTP 400)
        gt_feeds += [(f"/pools?sort=h24_volume_usd_desc&page={pg}", "gt_volume") for pg in range(1, pages + 1)]
    if cfg.get("use_geckoterminal_tx_pools", True):
        pages = int(cfg.get("geckoterminal_tx_pools_pages", 2))
        gt_feeds += [(f"/pools?sort=h24_tx_count_desc&page={pg}", "gt_volume") for pg in range(1, pages + 1)]
    if cfg.get("use_geckoterminal_new_pools", True):
        pages = int(cfg.get("geckoterminal_new_pools_pages", 2))
        gt_feeds += [(f"/new_pools?page={pg}", "gt_new") for pg in range(1, pages + 1)]
    gt_timeout = float(cfg.get("geckoterminal_timeout_seconds", 8.0))
    gt_counts: dict = {}
    quote_majors = quote_major_mints(cfg)
    excluded_mints = excluded_mint_set(cfg)
    for path, label in gt_feeds:
        try:
            data = http_get_json(GECKO + path, retries=2, timeout=gt_timeout)
        except Exception as e:  # ApiError, or an unexpected payload; keep discovery going
            print(f"  [warn] geckoterminal {path}: {e}", file=sys.stderr)
            continue
        n = 0
        _remember_gecko_pool_created(data, "solana")
        for addr in geckoterminal_pool_tokens(data, quote_majors):
            _funnel_add("raw_feed_items", 1)
            if addr in excluded_mints:
                continue
            before = len(addrs)
            add(addr, label)
            n += len(addrs) - before
        gt_counts[label] = gt_counts.get(label, 0) + n
        time.sleep(0.3)
    for label, n in gt_counts.items():
        sources[f"geckoterminal:{label[3:]}(new)"] = n

    if verbose:
        summary = ", ".join(f"{k}={v}" for k, v in sources.items())
        print(f"Discovery: {len(addrs)} unique Solana token addresses ({summary})")
    return addrs, tags


def fetch_pairs_for_tokens(addresses: list, chain: str = CHAIN) -> list:
    """Batch fetch pair data (tokens/v1/{chain}, up to 30 addresses per call)."""
    pairs: list = []
    for i in range(0, len(addresses), 30):
        chunk = addresses[i:i + 30]
        url = f"{API}/tokens/v1/{chain}/" + ",".join(chunk)
        try:
            data = http_get_json(url)
        except ApiError as e:
            print(f"  [warn] pair fetch: {e}", file=sys.stderr)
            continue
        if isinstance(data, dict):
            data = data.get("pairs") or []
        pairs.extend(p for p in data if isinstance(p, dict))
        _funnel_add("raw_pairs", sum(1 for p in data if isinstance(p, dict)))
        time.sleep(0.25)  # be polite to the public API
    return pairs


def best_pairs_by_token(pairs: list, wanted=None, chain: str = CHAIN) -> dict:
    """Highest-liquidity pair (on chain) per base token. Ethereum addresses are compared lowercased.

    On Ethereum, a wanted token that appears as the QUOTE token against a major (WETH/stable) is also matched.
    """
    best: dict = {}
    majors = ethereum_excluded_addresses({}) if chain == "ethereum" else set()
    for p in pairs:
        if p.get("chainId") != chain:
            continue
        addr = norm_addr(chain, (p.get("baseToken") or {}).get("address"))
        if chain == "ethereum":
            quote = norm_addr(chain, (p.get("quoteToken") or {}).get("address"))
            if (not addr or addr in majors) and quote and wanted is not None and quote in wanted and quote not in majors:
                addr = quote
        if not addr or (wanted is not None and addr not in wanted):
            continue
        liq = fnum((p.get("liquidity") or {}).get("usd"))
        if addr not in best or liq > fnum((best[addr].get("liquidity") or {}).get("usd")):
            best[addr] = p
    return best


def normalize(pair: dict) -> dict:
    tx1 = (pair.get("txns") or {}).get("h1") or {}
    buys, sells = int(fnum(tx1.get("buys"))), int(fnum(tx1.get("sells")))
    tx5 = (pair.get("txns") or {}).get("m5") or {}
    buys5, sells5 = int(fnum(tx5.get("buys"))), int(fnum(tx5.get("sells")))
    vol = pair.get("volume") or {}
    chg = pair.get("priceChange") or {}
    base = pair.get("baseToken") or {}
    pc1 = chg.get("h1")
    pc24 = chg.get("h24")
    pc5 = chg.get("m5")
    chain = pair.get("chainId") if pair.get("chainId") in SUPPORTED_CHAINS else CHAIN
    tok_addr = norm_addr(chain, base.get("address"))
    tok_sym = (base.get("symbol") or "?").strip()
    tok_name = base.get("name")
    if chain == "ethereum":
        quote = pair.get("quoteToken") or {}
        if (tok_addr in ethereum_excluded_addresses({}) and is_eth_address(quote.get("address"))
                and str(quote.get("address")).lower() not in ethereum_excluded_addresses({})):
            tok_addr = str(quote.get("address")).lower()
            tok_sym = (quote.get("symbol") or "?").strip()
            tok_name = quote.get("name")
    return {
        "chain": chain,
        "token_address": tok_addr,
        "symbol": tok_sym,
        "name": tok_name,
        "pair_address": norm_addr(chain, pair.get("pairAddress")),
        "dex": pair.get("dexId"),
        "url": pair.get("url") or dex_pair_url(chain, pair.get("pairAddress")),
        "price_usd": fnum(pair.get("priceUsd"), default=float("nan")),
        "liquidity_usd": fnum((pair.get("liquidity") or {}).get("usd")),
        "volume_1h_usd": fnum(vol.get("h1")),
        "volume_5m_usd": None if vol.get("m5") is None else fnum(vol.get("m5")),
        "boosts_active": fnum((pair.get("boosts") or {}).get("active")) if isinstance(pair.get("boosts"), dict) else 0.0,
        "volume_24h_usd": fnum(vol.get("h24")),
        "price_change_1h_pct": None if pc1 is None else fnum(pc1),
        "price_change_24h_pct": None if pc24 is None else fnum(pc24),
        "buys_1h": buys,
        "sells_1h": sells,
        "buy_sell_ratio_1h": buys / sells if sells > 0 else float(buys),
        "price_change_5m_pct": None if pc5 is None else fnum(pc5),
        "buys_5m": buys5,
        "sells_5m": sells5,
        "buy_sell_ratio_5m": buys5 / sells5 if sells5 > 0 else float(buys5),
        # None when DexScreener reports neither marketCap nor fdv (max market cap filter fails closed on it)
        "market_cap": None if (pair.get("marketCap") is None and pair.get("fdv") is None)
        else fnum(pair.get("marketCap") or pair.get("fdv")),
        "pair_created_at": pair.get("pairCreatedAt"),
        "pair_age_hours": pair_age_hours(pair.get("pairCreatedAt")),
    }



# GeckoTerminal pool_created_at captured during discovery, used when DexScreener omits pairCreatedAt.
# Keys: (chain, pool_address_lower) and (chain, token_address_lower) -> timestamps.
_GECKO_CREATED_BY_POOL: dict = {}
_GECKO_CREATED_BY_TOKEN: dict = {}


def _remember_gecko_pool_created(data, chain: str) -> None:
    """Record GeckoTerminal attributes.pool_created_at (ISO-8601) by pool address and token."""
    pools = (data or {}).get("data") if isinstance(data, dict) else None
    if not isinstance(pools, list):
        return
    prefix = "eth_" if chain == "ethereum" else "solana_"
    for pool in pools:
        if not isinstance(pool, dict):
            continue
        attrs = pool.get("attributes") or {}
        created = attrs.get("pool_created_at")
        if not created:
            continue
        pool_addr = attrs.get("address")
        if not pool_addr:
            pid = pool.get("id") or ""
            if isinstance(pid, str) and pid.startswith(prefix):
                pool_addr = pid[len(prefix):]
        if pool_addr:
            _GECKO_CREATED_BY_POOL[(chain, str(pool_addr).lower())] = created
        rel = pool.get("relationships") or {}
        for side in ("base_token", "quote_token"):
            tid = ((rel.get(side) or {}).get("data") or {}).get("id") or ""
            if isinstance(tid, str) and tid.startswith(prefix):
                tok = tid[len(prefix):]
                if tok:
                    bucket = _GECKO_CREATED_BY_TOKEN.setdefault((chain, tok.lower()), [])
                    if created not in bucket:
                        bucket.append(created)


def attach_gecko_pool_created(c: dict) -> None:
    """If DexScreener did not supply pairCreatedAt, attach GeckoTerminal pool_created_at."""
    if c.get("pair_created_at") or c.get("pairCreatedAt") or c.get("pool_created_at") or c.get("poolCreatedAt"):
        return
    chain = record_chain(c)
    pair = str(c.get("pair_address") or "").lower()
    if pair and (chain, pair) in _GECKO_CREATED_BY_POOL:
        c["pool_created_at"] = _GECKO_CREATED_BY_POOL[(chain, pair)]
        return
    tok = str(c.get("token_address") or "").lower()
    stamps = _GECKO_CREATED_BY_TOKEN.get((chain, tok)) or []
    # Only use a token-level timestamp when every recorded pool for that token agrees.
    if len(stamps) == 1:
        c["pool_created_at"] = stamps[0]


def created_epoch_ms(value):
    """Parse DexScreener pairCreatedAt (ms epoch) or GeckoTerminal pool_created_at (ISO-8601)."""
    if value is None or value == "" or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        v = float(value)
        if not math.isfinite(v) or v <= 0:
            return None
        if v < 1e11:  # seconds
            v *= 1000.0
        return v
    s = str(value).strip()
    if not s:
        return None
    try:
        v = float(s)
        if math.isfinite(v) and v > 0:
            if v < 1e11:
                v *= 1000.0
            return v
    except ValueError:
        pass
    try:
        iso = s[:-1] + "+00:00" if s.endswith("Z") else s
        dt = datetime.fromisoformat(iso)
        if dt.tzinfo is None:
            from datetime import timezone
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp() * 1000.0
    except (TypeError, ValueError, OverflowError):
        return None


def candidate_pool_age_hours(c: dict):
    """Age in hours from pairCreatedAt or pool_created_at. Returns (age_hours or None, source)."""
    saw_timestamp = False
    for key in ("pair_created_at", "pairCreatedAt", "pool_created_at", "poolCreatedAt"):
        if key not in c or c.get(key) in (None, ""):
            continue
        saw_timestamp = True
        ms = created_epoch_ms(c.get(key))
        if ms is None:
            continue
        return max((time.time() * 1000.0 - ms) / 3_600_000.0, 0.0), key
    if saw_timestamp:
        return None, "unparseable"
    age = c.get("pair_age_hours")
    if age is not None:
        try:
            age_f = float(age)
        except (TypeError, ValueError):
            age_f = None
        if age_f is not None and math.isfinite(age_f):
            return max(age_f, 0.0), "pair_age_hours"
    return None, None


def pool_age_window_failures(c: dict, cfg: dict) -> list:
    """Hard pool-age window: min_pool_age_minutes .. max_pool_age_hours.

    Off when both keys are absent. Missing or unparseable creation time fails closed.
    Exactly the minimum age and exactly the maximum age pass.
    """
    min_m = cfg.get("min_pool_age_minutes")
    max_h = cfg.get("max_pool_age_hours")
    if min_m is None and max_h is None:
        return []
    age, src = candidate_pool_age_hours(c)
    if age is None:
        sym = c.get("symbol") or "?"
        print(f"  [pool-age] skip {sym}: missing or unparseable pool creation timestamp "
              f"(checked pairCreatedAt and pool_created_at)", file=sys.stderr)
        c["pool_age_hours"] = None
        return ["pool-age-unknown"]
    c["pool_age_hours"] = age
    if c.get("pair_age_hours") is None:
        c["pair_age_hours"] = age
    fails = []
    if min_m is not None:
        try:
            min_minutes = float(min_m)
        except (TypeError, ValueError):
            min_minutes = None
        if min_minutes is not None and age * 60.0 + 1e-9 < min_minutes:
            fails.append("pool-age<min")
    if max_h is not None:
        try:
            max_hours = float(max_h)
        except (TypeError, ValueError):
            max_hours = None
        if max_hours is not None and age - 1e-9 > max_hours:
            fails.append("pool-age>max")
    return fails


def pair_age_hours(created_ms):
    try:
        if not created_ms:
            return None
        return max((time.time() * 1000.0 - float(created_ms)) / 3_600_000.0, 0.0)
    except (TypeError, ValueError):
        return None


def fmt_age(h) -> str:
    if h is None:
        return "n/a"
    if h < 1:
        return f"{h * 60:.0f}m"
    if h < 48:
        return f"{h:.1f}h"
    return f"{h / 24:.1f}d"


def is_excluded(c: dict, cfg: dict) -> bool:
    sym = c["symbol"].upper().lstrip("$")
    if record_chain(c) == "ethereum":
        if sym in ethereum_excluded_symbols(cfg):
            return True
        if c.get("token_address") and str(c.get("token_address")).lower() in ethereum_excluded_addresses(cfg):
            return True
        if is_blocked_buy_token("ethereum", c.get("token_address"), cfg):
            return True
        return (not math.isfinite(c["price_usd"])) or c["price_usd"] <= 0
    if sym in {str(x).upper().lstrip("$") for x in cfg["excluded_symbols"]}:
        return True
    if c.get("token_address") and c.get("token_address") in excluded_mint_set(cfg):
        return True
    if is_blocked_buy_token(record_chain(c), c.get("token_address"), cfg):
        return True
    return (not math.isfinite(c["price_usd"])) or c["price_usd"] <= 0


def filter_failures(c: dict, cfg: dict) -> list:
    fails = []
    if c["liquidity_usd"] < cfg["min_liquidity_usd"]:
        fails.append("liquidity")
    if c["volume_24h_usd"] < cfg["min_volume_24h_usd"]:
        fails.append("vol24h")
    if c["volume_1h_usd"] < cfg["min_volume_1h_usd"]:
        fails.append("vol1h")
    if c["price_change_1h_pct"] is None or c["price_change_1h_pct"] < cfg["min_price_change_1h_pct"]:
        fails.append("chg1h")
    if cfg.get("max_price_change_1h_pct") is not None and c["price_change_1h_pct"] is not None and c["price_change_1h_pct"] > cfg["max_price_change_1h_pct"]:
        fails.append("chg1h>max")
    if c["price_change_24h_pct"] is not None and c["price_change_24h_pct"] > cfg["max_price_change_24h_pct"]:
        if not extended_24h_pump_allowed(c, cfg):
            fails.append("chg24h>max")
    if c["buy_sell_ratio_1h"] < cfg["min_buy_sell_ratio_1h"]:
        fails.append("buy/sell")
    if cfg.get("min_txns_1h") and ("buys_1h" in c or "sells_1h" in c):
        txns = int(fnum(c.get("buys_1h"))) + int(fnum(c.get("sells_1h")))
        if txns < int(cfg["min_txns_1h"]):
            fails.append("txns1h")
    min_age_hard = cfg.get("min_pair_age_hours_hard")
    if min_age_hard is not None:
        age = c.get("pair_age_hours")
        if age is None and c.get("pair_created_at"):
            age = pair_age_hours(c.get("pair_created_at"))
        if age is None and cfg.get("reject_unknown_pair_age", True):
            fails.append("pair-age-unknown")
        elif age is not None and age < fnum(min_age_hard):
            fails.append("pair-age<min")
    fails.extend(momentum_5m_failures(c, cfg))
    fails.extend(quality_failures(c, cfg))
    fails.extend(market_cap_failures(c, cfg))
    fails.extend(pool_age_window_failures(c, cfg))
    return fails


def market_cap_failures(c: dict, cfg: dict) -> list:
    """Max market cap entry filter (config max_market_cap_usd). Off when absent, null, or <= 0.
    Rejects market cap > max_market_cap_usd (exactly the cap passes). Missing/zero/invalid market cap
    fails closed (market_cap_missing). No age cap is applied here."""
    raw_max = cfg.get("max_market_cap_usd")
    if raw_max is None:
        return []
    max_mc = fnum(raw_max)
    if max_mc <= 0:
        return []
    mc = c.get("market_cap")
    if mc is None:
        return ["mc:missing"]
    try:
        mc = float(mc)
    except (TypeError, ValueError):
        return ["mc:missing"]
    if not math.isfinite(mc) or mc <= 0:
        return ["mc:missing"]
    if mc > max_mc:
        return ["mc>max"]
    return []


def extended_24h_pump_allowed(c: dict, cfg: dict) -> bool:
    """A 24h gain above max_price_change_24h_pct is allowed only up to extended_max_price_change_24h_pct when the
    move is still being actively bought: 1h buy/sell >= extended_24h_min_buy_sell_ratio_1h and
    1h volume >= extended_24h_min_volume_1h_usd (e.g. SI #20: +368% 24h, B/S 2.13, vol1h $80K won;
    ADAM +370% 24h, B/S 1.19 lost)."""
    ext = cfg.get("extended_max_price_change_24h_pct")
    pc24 = c.get("price_change_24h_pct")
    if ext is None or pc24 is None or pc24 > fnum(ext):
        return False
    return (fnum(c.get("buy_sell_ratio_1h")) >= fnum(cfg.get("extended_24h_min_buy_sell_ratio_1h"), 1.6)
            and fnum(c.get("volume_1h_usd")) >= fnum(cfg.get("extended_24h_min_volume_1h_usd"), 20000.0))


DEFAULT_ENTRY_QUALITY = {
    "enabled": True,
    "late_pump_24h_pct": 150.0,
    "late_pump_min_buy_sell_ratio_1h": 1.6,
    "min_pair_age_hours": 3.0,
    "young_pair_min_buy_sell_ratio_1h": 1.6,
    "young_pair_min_volume_1h_usd": 20000.0,
}


def quality_cfg(cfg: dict) -> dict:
    q = dict(DEFAULT_ENTRY_QUALITY)
    q.update({k: v for k, v in (cfg.get("entry_quality") or {}).items() if k in DEFAULT_ENTRY_QUALITY})
    return q


def quality_failures(c: dict, cfg: dict) -> list:
    """Extra entry-quality gates from the 20-trade audit.

    late-pump: a coin already up more than late_pump_24h_pct over 24h must still show strong 1h buying
      (B/S >= late_pump_min_buy_sell_ratio_1h); ADAM (+370%, B/S 1.19) and SAKURA (+443%, B/S 1.23) dumped.
    young-pair: pairs younger than min_pair_age_hours are only allowed with strong 1h buying AND volume
      (SI #20, 2.0h, B/S 2.13, vol1h $80K won; OFF, 1.4h, B/S 1.51, stopped out in 7 minutes).
    """
    q = quality_cfg(cfg)
    if not q.get("enabled", True):
        return []
    fails = []
    bs = fnum(c.get("buy_sell_ratio_1h"))
    pc24 = c.get("price_change_24h_pct")
    if pc24 is not None and pc24 > fnum(q["late_pump_24h_pct"]) and bs < fnum(q["late_pump_min_buy_sell_ratio_1h"]):
        fails.append("late-pump")
    age = c.get("pair_age_hours")
    if age is not None and age < fnum(q["min_pair_age_hours"]):
        if bs < fnum(q["young_pair_min_buy_sell_ratio_1h"]) or fnum(c.get("volume_1h_usd")) < fnum(q["young_pair_min_volume_1h_usd"]):
            fails.append("young-pair")
    return fails


# --------------------------------------------------------------------------- 5-minute momentum confirmation (entries)
DEFAULT_MOMENTUM_5M = {
    "enabled": True,
    "min_price_change_5m_pct": -1.5,
    "min_buy_sell_ratio_5m": 1.0,
    "reject_if_m5_missing": True,
}


def momentum_5m_cfg(cfg: dict) -> dict:
    m = dict(DEFAULT_MOMENTUM_5M)
    m.update({k: v for k, v in (cfg.get("momentum_confirmation_5m") or {}).items() if k in DEFAULT_MOMENTUM_5M})
    return m


def momentum_5m_failures(c: dict, cfg: dict) -> list:
    """Reject entries whose last 5 minutes are falling or sell-dominated (DexScreener m5 data).

    priceChange.m5 must be >= min_price_change_5m_pct. The m5 buy/sell ratio is only checked when the
    last 5 minutes had at least one trade. Candidates without m5 fields (e.g. hand-built dicts) are
    rejected only if reject_if_m5_missing is true AND the key is present but null; a missing key means
    the data source did not supply m5 at all and is left to the other filters.
    """
    m = momentum_5m_cfg(cfg)
    if not m.get("enabled", True):
        return []
    fails = []
    if "price_change_5m_pct" in c:
        pc5 = c.get("price_change_5m_pct")
        if pc5 is None:
            if m.get("reject_if_m5_missing", True):
                fails.append("chg5m:n/a")
        elif pc5 < fnum(m["min_price_change_5m_pct"], -1.5):
            fails.append("chg5m")
    if "buys_5m" in c or "sells_5m" in c:
        b, sl = int(fnum(c.get("buys_5m"))), int(fnum(c.get("sells_5m")))
        if b + sl > 0:
            ratio = b / sl if sl > 0 else float(b)
            if ratio < fnum(m["min_buy_sell_ratio_5m"], 1.0):
                fails.append("buy/sell5m")
    return fails


EARLY_TRENDING_DEFAULTS = {
    "enabled": True,
    "trending_feed_bonus": 6.0,
    "new_feed_bonus": 3.0,
    "young_pair_hours": 24.0,
    "young_pair_bonus": 8.0,
    "recent_pair_hours": 72.0,
    "recent_pair_bonus": 4.0,
    "require_momentum_and_buy_pressure": True,
}
TRENDING_LABELS = {"gt_trending", "ds_boost"}
NEW_LABELS = {"gt_new", "ds_profile"}


def early_cfg(cfg: dict) -> dict:
    e = dict(EARLY_TRENDING_DEFAULTS)
    e.update(cfg.get("early_trending") or {})
    return e


def score(c: dict, cfg: dict | None = None) -> float:
    """Momentum + buy pressure + volume/liquidity turnover (+ early/trending boost), capped so outliers don't dominate."""
    momentum = max(min(c["price_change_1h_pct"] or 0.0, 50.0), -50.0)        # up to 50
    pressure = max(min((c["buy_sell_ratio_1h"] - 1.0) * 20.0, 30.0), -30.0)  # up to 30
    turnover = c["volume_1h_usd"] / c["liquidity_usd"] if c["liquidity_usd"] > 0 else 0.0
    activity = min(turnover, 2.0) * 10.0                                       # up to 20
    depth = min(max(math.log10(max(c["liquidity_usd"], 1.0)) - 4.0, 0.0), 3.0) * 2.0  # up to 6
    base = momentum + pressure + activity + depth
    c["base_score"] = round(base, 2)
    c["early_bonus"] = 0.0
    c["early_notes"] = []
    if cfg is not None:
        e = early_cfg(cfg)
        if e["enabled"]:
            strong = True
            if e["require_momentum_and_buy_pressure"]:
                strong = ((c["price_change_1h_pct"] or 0.0) >= cfg["min_price_change_1h_pct"]
                          and c["buy_sell_ratio_1h"] >= cfg["min_buy_sell_ratio_1h"])
            feeds = c.get("feeds") or set()
            bonus = 0.0
            if strong:
                if feeds & TRENDING_LABELS:
                    bonus += e["trending_feed_bonus"]
                    c["early_notes"].append("trending")
                if feeds & NEW_LABELS:
                    bonus += e["new_feed_bonus"]
                    c["early_notes"].append("new-feed")
                age = c.get("pair_age_hours")
                if age is not None and age <= e["young_pair_hours"]:
                    bonus += e["young_pair_bonus"]
                    c["early_notes"].append("young<24h" if e["young_pair_hours"] == 24.0 else f"young<{e['young_pair_hours']:g}h")
                elif age is not None and age <= e["recent_pair_hours"]:
                    bonus += e["recent_pair_bonus"]
                    c["early_notes"].append("recent<72h" if e["recent_pair_hours"] == 72.0 else f"recent<{e['recent_pair_hours']:g}h")
            c["early_bonus"] = round(bonus, 2)
    return round(base + c["early_bonus"], 2)


# --------------------------------------------------------------------------- smart-money / whale-flow + social buzz signals (ranking only)
# These signals NEVER change c["qualifies"], c["failures"], security results or conviction tiers. They only add a
# bounded score adjustment used for ranking, so a buzzed/whale-backed coin can be preferred among candidates that
# already passed every entry filter, safety gate and min_conviction_tier. Every external call degrades gracefully.
SMART_MONEY_DEFAULTS = {
    "enabled": True,
    "ranking_only_when_momentum_ok": True,
    "max_bonus": 12.0,
    "max_penalty": 6.0,
    "min_trades_5m": 6,
    "volume_accel_ratio": 1.8,
    "volume_accel_weight": 4.0,
    "buy_sell_5m_imbalance_min": 0.2,
    "buy_sell_5m_weight": 4.0,
    "trade_size_spike_ratio": 1.5,
    "trade_size_spike_weight": 2.0,
    "use_geckoterminal_pool_stats": True,
    "unique_buyer_weight": 4.0,
    "unique_buyer_ratio_min": 1.25,
    "broad_participation_buyers_per_buy_min": 0.6,
    "concentrated_buyers_per_buy_max": 0.3,
    "concentrated_penalty": 2.0,
    "use_geckoterminal_trades": True,
    "whale_trade_min_usd": 1000.0,
    "whale_flow_weight": 4.0,
    "whale_net_sell_penalty": 3.0,
    "max_trade_pools": 10,
    "tracked_wallet_weight": 6.0,
    "tracked_wallet_sell_penalty": 4.0,
    "tracked_smart_wallets": [],
    "request_timeout_seconds": 6.0,
}
SOCIAL_BUZZ_DEFAULTS = {
    "enabled": True,
    "ranking_only_when_momentum_ok": True,
    "max_bonus": 10.0,
    "use_dexscreener_boosts": True,
    "boost_amount_full": 100.0,
    "boost_weight": 3.0,
    "takeover_weight": 2.0,
    "profile_weight": 1.0,
    "x_buzz_cache_file": "x_buzz_cache.json",
    "x_buzz_ttl_minutes": 60.0,
    "x_buzz_weight": 6.0,
    "x_buzz_negative_penalty": 3.0,
    "request_timeout_seconds": 6.0,
}
SIGNAL_BOOST_FEEDS = ("ds_boost",)
SIGNAL_TAKEOVER_FEEDS = ("ds_takeover",)
SIGNAL_PROFILE_FEEDS = ("ds_profile",)
GECKO_NETWORK = {"solana": "solana", "ethereum": "eth"}
X_BUZZ_CACHE_PATH = os.path.join(BASE_DIR, "x_buzz_cache.json")


def smart_money_cfg(cfg: dict) -> dict:
    s = dict(SMART_MONEY_DEFAULTS)
    s.update(cfg.get("smart_money") or {})
    return s


def social_buzz_cfg(cfg: dict) -> dict:
    s = dict(SOCIAL_BUZZ_DEFAULTS)
    s.update(cfg.get("social_buzz") or {})
    return s


def _signal_http(url: str, timeout: float):
    """Single-attempt, short-timeout GET for optional signal feeds. Returns None on ANY failure (never raises)."""
    try:
        return http_get_json(url, retries=1, timeout=timeout)
    except Exception:
        return None


def _clamp(v: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, v))


def _momentum_ok(c: dict, cfg: dict) -> bool:
    return ((c.get("price_change_1h_pct") or 0.0) >= fnum(cfg.get("min_price_change_1h_pct"), 0.0)
            and fnum(c.get("buy_sell_ratio_1h")) >= fnum(cfg.get("min_buy_sell_ratio_1h"), 0.0))


# ------------------------------------------------------------------ X buzz cache (file-backed; filled by routine runs via MCP)
def x_buzz_cache_path(cfg: dict) -> str:
    p = str(social_buzz_cfg(cfg).get("x_buzz_cache_file") or "x_buzz_cache.json")
    return p if os.path.isabs(p) else os.path.join(BASE_DIR, p)


def _parse_iso(ts):
    try:
        if ts is None:
            return None
        if isinstance(ts, (int, float)):
            return datetime.fromtimestamp(float(ts) / (1000.0 if ts > 1e11 else 1.0)).astimezone()
        d = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        return d.astimezone() if d.tzinfo else d.astimezone()
    except (TypeError, ValueError, OSError, OverflowError):
        return None


def _buzz_key(chain: str, token) -> tuple:
    ch = str(chain or "solana").lower()
    ch = "ethereum" if ch in ("eth", "ethereum") else ("solana" if ch in ("sol", "solana") else ch)
    return ch, norm_addr(ch, token)


def _norm_buzz_entry(e, default_updated=None) -> dict | None:
    if not isinstance(e, dict):
        return None
    tok = e.get("token_address") or e.get("token") or e.get("address") or e.get("mint")
    if not tok:
        return None
    chain = e.get("chain") or ("ethereum" if str(tok).startswith("0x") else "solana")
    ch, tok = _buzz_key(chain, tok)
    if ch not in SUPPORTED_CHAINS or not tok:
        return None
    buzz = e.get("buzz_score", e.get("buzz", e.get("score")))
    if buzz is None and e.get("mentions") is not None:
        buzz = min(fnum(e.get("mentions")) * 10.0, 100.0)
    out = {"chain": ch, "token_address": tok, "symbol": e.get("symbol"),
           "buzz_score": _clamp(fnum(buzz, 0.0), 0.0, 100.0),
           "mentions": e.get("mentions"), "sentiment": e.get("sentiment"),
           "note": (str(e.get("note"))[:200] if e.get("note") else None),
           "updated_at": e.get("updated_at") or default_updated}
    return out


def load_x_buzz_cache(cfg: dict, now: datetime | None = None) -> dict:
    """Read x_buzz_cache.json. Returns {"entries": {(chain, token): entry}, "fresh": n, "stale": n, "status": str}.

    Missing / unreadable / malformed cache -> empty entries (never raises). Entries older than the TTL are ignored.
    Accepted layouts: {"updated_at": ..., "entries": [ {...}, ... ]} or {"entries": {"<chain>:<token>": {...}}}
    or a bare list of entries.
    """
    now = now or datetime.now().astimezone()
    ttl = fnum(social_buzz_cfg(cfg).get("x_buzz_ttl_minutes"), 60.0)
    path = x_buzz_cache_path(cfg)
    res = {"entries": {}, "fresh": 0, "stale": 0, "status": "missing", "path": path, "ttl_minutes": ttl}
    if not os.path.exists(path):
        return res
    try:
        with open(path) as f:
            data = json.load(f)
    except Exception as e:
        res["status"] = f"unreadable ({type(e).__name__})"
        return res
    default_updated = None
    raw = []
    if isinstance(data, list):
        raw = data
    elif isinstance(data, dict):
        default_updated = data.get("updated_at")
        ents = data.get("entries", data.get("tokens", []))
        if isinstance(ents, dict):
            for k, v in ents.items():
                if isinstance(v, dict):
                    v = dict(v)
                    if not (v.get("token_address") or v.get("token") or v.get("address") or v.get("mint")):
                        if ":" in str(k):
                            ch, tok = str(k).split(":", 1)
                            v["chain"], v["token_address"] = ch, tok
                        else:
                            v["token_address"] = k
                    raw.append(v)
        elif isinstance(ents, list):
            raw = ents
    else:
        res["status"] = "malformed"
        return res
    res["status"] = "ok"
    for e in raw:
        n = _norm_buzz_entry(e, default_updated)
        if not n:
            continue
        ts = _parse_iso(n.get("updated_at"))
        if ts is None:
            res["stale"] += 1
            continue
        age_min = (now - ts).total_seconds() / 60.0
        if age_min > ttl or age_min < -10:
            res["stale"] += 1
            continue
        n["age_minutes"] = round(max(age_min, 0.0), 1)
        key = (n["chain"], n["token_address"])
        prev = res["entries"].get(key)
        if prev is None or fnum(n.get("age_minutes")) <= fnum(prev.get("age_minutes")):
            res["entries"][key] = n
    res["fresh"] = len(res["entries"])
    return res


def x_buzz_sentiment_negative(v) -> bool:
    if v is None:
        return False
    if isinstance(v, (int, float)):
        return float(v) < -0.2
    return str(v).strip().lower() in ("negative", "bearish", "neg", "bad", "fud")


# ------------------------------------------------------------------ DexScreener boosts (live, public, no key)
def fetch_dexscreener_boosts(cfg: dict) -> tuple:
    """Return ({(chain, token): {"amount": float, "takeover": bool, "profile": bool}}, status_notes)."""
    s = social_buzz_cfg(cfg)
    timeout = fnum(s.get("request_timeout_seconds"), 6.0)
    out: dict = {}
    notes = []
    feeds = [("/token-boosts/top/v1", "boost"), ("/token-boosts/latest/v1", "boost"),
             ("/community-takeovers/latest/v1", "takeover"), ("/token-profiles/latest/v1", "profile")]
    ok = 0
    for ep, kind in feeds:
        data = _signal_http(API + ep, timeout)
        if data is None:
            notes.append(f"{ep.strip('/')} unavailable")
            continue
        ok += 1
        if isinstance(data, dict):
            data = data.get("pairs") or data.get("data") or []
        for item in data if isinstance(data, list) else []:
            if not isinstance(item, dict):
                continue
            ch = str(item.get("chainId") or "").lower()
            if ch not in SUPPORTED_CHAINS:
                continue
            tok = norm_addr(ch, item.get("tokenAddress"))
            if not tok:
                continue
            rec = out.setdefault((ch, tok), {"amount": 0.0, "takeover": False, "profile": False, "boosted": False})
            if kind == "boost":
                rec["boosted"] = True
                rec["amount"] = max(rec["amount"], fnum(item.get("totalAmount"), fnum(item.get("amount"))))
            elif kind == "takeover" or item.get("cto"):
                rec["takeover"] = True
            else:
                rec["profile"] = True
    return out, (notes if ok < len(feeds) else [])


# ------------------------------------------------------------------ GeckoTerminal pool stats / trades (public, no key)
def fetch_gecko_pool_stats(chain: str, pools: list, cfg: dict) -> dict | None:
    """Batch pool stats incl. unique buyers/sellers. Returns {pool_lower: attributes} or None if unavailable."""
    if not pools:
        return {}
    net = GECKO_NETWORK.get(chain)
    if not net:
        return {}
    timeout = fnum(smart_money_cfg(cfg).get("request_timeout_seconds"), 6.0)
    out: dict = {}
    got_any = False
    for i in range(0, len(pools), 30):
        chunk = pools[i:i + 30]
        data = _signal_http(f"https://api.geckoterminal.com/api/v2/networks/{net}/pools/multi/"
                            + ",".join(urllib.parse.quote(str(p), safe="") for p in chunk), timeout)
        if not isinstance(data, dict) or not isinstance(data.get("data"), list):
            continue
        got_any = True
        for item in data["data"]:
            a = (item or {}).get("attributes") or {}
            if a.get("address"):
                out[str(a["address"]).lower()] = a
    return out if got_any else None


def fetch_gecko_pool_trades(chain: str, pool: str, cfg: dict):
    net = GECKO_NETWORK.get(chain)
    if not net or not pool:
        return None
    timeout = fnum(smart_money_cfg(cfg).get("request_timeout_seconds"), 6.0)
    data = _signal_http(f"https://api.geckoterminal.com/api/v2/networks/{net}/pools/"
                        f"{urllib.parse.quote(str(pool), safe='')}/trades", timeout)
    if not isinstance(data, dict) or not isinstance(data.get("data"), list):
        return None
    return [(x or {}).get("attributes") or {} for x in data["data"]]


def tracked_wallet_set(cfg: dict) -> dict:
    """tracked_smart_wallets: list of address strings or {"chain": ..., "address": ..., "label": ...}.
    Returns {(chain or '*', addr_norm): label}."""
    out = {}
    for w in smart_money_cfg(cfg).get("tracked_smart_wallets") or []:
        label = None
        if isinstance(w, dict):
            addr, ch, label = w.get("address"), w.get("chain"), w.get("label")
        else:
            addr, ch = w, None
        if not addr:
            continue
        addr = str(addr).strip()
        if ch:
            ch = str(ch).lower()
            ch = "ethereum" if ch == "eth" else ch
        else:
            ch = "ethereum" if addr.startswith("0x") else "solana"
        out[(ch, addr.lower() if ch == "ethereum" else addr)] = label or (addr[:6] + "...")
    return out


def analyze_trades(trades: list, cfg: dict, chain: str) -> dict:
    s = smart_money_cfg(cfg)
    whale_min = fnum(s.get("whale_trade_min_usd"), 1000.0)
    tracked = tracked_wallet_set(cfg)
    wb = ws = 0.0
    n_wb = n_ws = 0
    tb = ts_ = 0
    labels = set()
    total = 0
    for t in trades or []:
        if not isinstance(t, dict) or t.get("is_anomalous"):
            continue
        usd = fnum(t.get("volume_in_usd"))
        kind = str(t.get("kind") or "").lower()
        if kind not in ("buy", "sell"):
            continue
        total += 1
        if usd >= whale_min:
            if kind == "buy":
                wb += usd
                n_wb += 1
            else:
                ws += usd
                n_ws += 1
        w = str(t.get("tx_from_address") or "")
        key = (chain, w.lower() if chain == "ethereum" else w)
        if tracked and key in tracked:
            labels.add(tracked[key])
            if kind == "buy":
                tb += 1
            else:
                ts_ += 1
    return {"trades": total, "whale_buy_usd": wb, "whale_sell_usd": ws, "whale_buys": n_wb, "whale_sells": n_ws,
            "tracked_buys": tb, "tracked_sells": ts_, "tracked_labels": sorted(labels)}


# ------------------------------------------------------------------ scoring
def smart_money_score(c: dict, cfg: dict, pool_stats: dict | None = None, trade_stats: dict | None = None) -> tuple:
    """Return (adjustment, notes). Uses DexScreener 5m/1h flow already on the candidate, plus optional
    GeckoTerminal unique buyer/seller counts and recent large ("whale") trades / tracked wallets."""
    s = smart_money_cfg(cfg)
    notes: list = []
    adj = 0.0
    v5, v1 = c.get("volume_5m_usd"), fnum(c.get("volume_1h_usd"))
    b5, s5 = int(fnum(c.get("buys_5m"))), int(fnum(c.get("sells_5m")))
    b1, s1 = int(fnum(c.get("buys_1h"))), int(fnum(c.get("sells_1h")))
    tx5 = b5 + s5
    # 1) 5m vs 1h volume acceleration (5m pace vs hourly pace)
    if v5 is not None and v1 > 0:
        accel = (fnum(v5) * 12.0) / v1
        c["volume_accel_ratio"] = round(accel, 2)
        thr = fnum(s["volume_accel_ratio"], 1.8)
        if accel >= thr and tx5 >= int(s["min_trades_5m"]):
            adj += fnum(s["volume_accel_weight"]) * _clamp((accel - thr) / max(thr, 0.1) + 0.5, 0.5, 1.0)
            notes.append(f"vol-accel {accel:.1f}x")
    # 2) 5m buy/sell imbalance (large recent net buying)
    if tx5 >= int(s["min_trades_5m"]):
        imb = (b5 - s5) / tx5
        thr = fnum(s["buy_sell_5m_imbalance_min"], 0.2)
        if imb >= thr:
            adj += fnum(s["buy_sell_5m_weight"]) * _clamp(imb, 0.0, 1.0)
            notes.append(f"5m buys {b5}/{s5}")
        elif imb <= -thr:
            adj -= fnum(s["buy_sell_5m_weight"]) * 0.5 * _clamp(-imb, 0.0, 1.0)
            notes.append(f"5m sells {s5}>{b5}")
    # 3) average trade-size spike: bigger tickets in the last 5m than the 1h average
    if v5 is not None and tx5 >= int(s["min_trades_5m"]) and (b1 + s1) > 0 and v1 > 0:
        spike = (fnum(v5) / tx5) / (v1 / (b1 + s1))
        thr = fnum(s["trade_size_spike_ratio"], 1.5)
        if spike >= thr:
            adj += fnum(s["trade_size_spike_weight"]) * _clamp(spike / (thr * 2.0), 0.5, 1.0)
            notes.append(f"trade-size {spike:.1f}x")
    # 4) unique buyers vs sellers (GeckoTerminal)
    if pool_stats:
        h1 = ((pool_stats.get("transactions") or {}).get("h1")) or {}
        buyers, sellers = fnum(h1.get("buyers")), fnum(h1.get("sellers"))
        buys = fnum(h1.get("buys"))
        if buyers + sellers > 0:
            ratio = buyers / sellers if sellers > 0 else buyers
            if ratio >= fnum(s["unique_buyer_ratio_min"], 1.25):
                adj += fnum(s["unique_buyer_weight"]) * _clamp((ratio - 1.0) / 1.5, 0.4, 1.0)
                notes.append(f"unique buyers {int(buyers)}/{int(sellers)}")
            elif ratio < 0.8:
                adj -= fnum(s["unique_buyer_weight"]) * 0.5
                notes.append(f"unique sellers {int(sellers)}>{int(buyers)}")
            if buys >= 20 and buyers > 0:
                bpb = buyers / buys
                if bpb <= fnum(s["concentrated_buyers_per_buy_max"], 0.3):
                    adj -= fnum(s["concentrated_penalty"])
                    notes.append(f"concentrated buyers ({bpb:.2f}/buy)")
    # 5) whale trades + tracked smart wallets (GeckoTerminal recent trades)
    if trade_stats:
        wb, ws = trade_stats["whale_buy_usd"], trade_stats["whale_sell_usd"]
        if wb + ws > 0:
            net = (wb - ws) / (wb + ws)
            if net > 0.2:
                adj += fnum(s["whale_flow_weight"]) * net
                notes.append(f"whale buys {fmt_big(wb)} vs sells {fmt_big(ws)}")
            elif net < -0.2:
                adj -= fnum(s["whale_net_sell_penalty"]) * -net
                notes.append(f"whale sells {fmt_big(ws)} vs buys {fmt_big(wb)}")
        tb, tsl = trade_stats["tracked_buys"], trade_stats["tracked_sells"]
        if tb or tsl:
            lab = ",".join(trade_stats["tracked_labels"][:3])
            if tb > tsl:
                adj += fnum(s["tracked_wallet_weight"])
                notes.append(f"tracked wallet bought ({lab})")
            elif tsl > tb:
                adj -= fnum(s["tracked_wallet_sell_penalty"])
                notes.append(f"tracked wallet sold ({lab})")
    adj = _clamp(adj, -fnum(s["max_penalty"]), fnum(s["max_bonus"]))
    return round(adj, 2), notes


def social_buzz_score(c: dict, cfg: dict, boosts: dict | None, xbuzz: dict | None) -> tuple:
    s = social_buzz_cfg(cfg)
    notes: list = []
    adj = 0.0
    ch = record_chain(c)
    key = (ch, norm_addr(ch, c.get("token_address")))
    feeds = c.get("feeds") or set()
    info = (boosts or {}).get(key) or {}
    amount = max(fnum(info.get("amount")), fnum(c.get("boosts_active")))
    if amount > 0 or info.get("boosted") or (feeds & set(SIGNAL_BOOST_FEEDS)):
        full = max(fnum(s["boost_amount_full"], 100.0), 1.0)
        frac = _clamp(amount / full, 0.34, 1.0) if amount > 0 else 0.5
        adj += fnum(s["boost_weight"]) * frac
        notes.append(f"DS boost {int(amount)}" if amount > 0 else "DS boost")
    if info.get("takeover") or (feeds & set(SIGNAL_TAKEOVER_FEEDS)):
        adj += fnum(s["takeover_weight"])
        notes.append("community takeover")
    elif info.get("profile") or (feeds & set(SIGNAL_PROFILE_FEEDS)):
        adj += fnum(s["profile_weight"])
        notes.append("DS profile")
    xb = ((xbuzz or {}).get("entries") or {}).get(key)
    if xb:
        if x_buzz_sentiment_negative(xb.get("sentiment")):
            adj -= fnum(s["x_buzz_negative_penalty"])
            notes.append(f"X buzz negative ({xb['buzz_score']:.0f})")
        else:
            adj += fnum(s["x_buzz_weight"]) * xb["buzz_score"] / 100.0
            m = f", {int(fnum(xb['mentions']))} posts" if xb.get("mentions") is not None else ""
            notes.append(f"X buzz {xb['buzz_score']:.0f}{m}")
    adj = _clamp(adj, -fnum(s["x_buzz_negative_penalty"]), fnum(s["max_bonus"]))
    return round(adj, 2), notes


def apply_signal_boosts(cands: list, cfg: dict, verbose=True) -> dict:
    """Attach smart-money / whale-flow and social-buzz ranking adjustments to candidates and re-sort.

    Ranking only: never touches qualifies / failures / security / conviction. Positive boosts are only applied
    to candidates whose 1h momentum and buy pressure already meet the entry minimums (same rule as the
    early/trending bonus), so signals cannot lift a flat or falling coin above real breakouts. Penalties apply
    to everyone. Any failure leaves candidates unchanged apart from zero signal fields.
    """
    summary = {"smart_money": "off", "social_buzz": "off", "gecko_pool_stats": "off", "gecko_trades": "off",
               "x_buzz": "off", "ds_boosts": "off"}
    for c in cands:
        c.setdefault("smart_money_adj", 0.0)
        c.setdefault("social_buzz_adj", 0.0)
        c.setdefault("signal_adj", 0.0)
        c.setdefault("signal_notes", [])
    sm, sb = smart_money_cfg(cfg), social_buzz_cfg(cfg)
    if not cands or not (sm.get("enabled", True) or sb.get("enabled", True)):
        return summary
    try:
        boosts, boost_notes, xbuzz = {}, [], {"entries": {}, "status": "off", "fresh": 0, "stale": 0}
        if sb.get("enabled", True):
            if sb.get("use_dexscreener_boosts", True):
                boosts, boost_notes = fetch_dexscreener_boosts(cfg)
                summary["ds_boosts"] = "ok" if not boost_notes else "partial/unavailable: " + ", ".join(boost_notes)
            xbuzz = load_x_buzz_cache(cfg)
            summary["x_buzz"] = (f"{xbuzz['status']}, {xbuzz['fresh']} fresh, {xbuzz['stale']} expired/undated"
                                 if xbuzz["status"] != "missing" else "no cache file yet")

        # enrichment targets: candidates that qualify on market filters, best first, capped
        targets = sorted([c for c in cands if c.get("qualifies")], key=lambda c: c.get("score", 0.0), reverse=True)
        pool_stats_by: dict = {}
        trades_by: dict = {}
        if sm.get("enabled", True) and targets:
            if sm.get("use_geckoterminal_pool_stats", True):
                ok_any = False
                for ch in SUPPORTED_CHAINS:
                    pools = [c["pair_address"] for c in targets if record_chain(c) == ch and c.get("pair_address")]
                    res = fetch_gecko_pool_stats(ch, pools, cfg)
                    if res is None:
                        continue
                    ok_any = True
                    for c in targets:
                        if record_chain(c) == ch and str(c.get("pair_address") or "").lower() in res:
                            pool_stats_by[id(c)] = res[str(c["pair_address"]).lower()]
                summary["gecko_pool_stats"] = "ok" if ok_any else "unavailable"
            if sm.get("use_geckoterminal_trades", True):
                cap = max(0, int(sm.get("max_trade_pools", 10)))
                ok_n = fail_n = 0
                for c in targets[:cap]:
                    tr = fetch_gecko_pool_trades(record_chain(c), c.get("pair_address"), cfg)
                    if tr is None:
                        fail_n += 1
                        if fail_n >= 2 and ok_n == 0:
                            break  # endpoint down / rate limited: stop trying
                        continue
                    ok_n += 1
                    trades_by[id(c)] = analyze_trades(tr, cfg, record_chain(c))
                summary["gecko_trades"] = f"ok ({ok_n} pools)" if ok_n else ("unavailable" if fail_n else "none")

        n_sm = n_sb = 0
        for c in cands:
            notes: list = []
            mom = _momentum_ok(c, cfg)
            sm_adj = sb_adj = 0.0
            if sm.get("enabled", True):
                sm_adj, n1 = smart_money_score(c, cfg, pool_stats_by.get(id(c)), trades_by.get(id(c)))
                if sm_adj > 0 and sm.get("ranking_only_when_momentum_ok", True) and not mom:
                    sm_adj = 0.0
                    n1 = n1 + ["boost held: 1h momentum/buy pressure below entry minimum"] if n1 else n1
                notes += n1
            if sb.get("enabled", True):
                sb_adj, n2 = social_buzz_score(c, cfg, boosts, xbuzz)
                if sb_adj > 0 and sb.get("ranking_only_when_momentum_ok", True) and not mom:
                    sb_adj = 0.0
                    n2 = n2 + ["boost held: 1h momentum/buy pressure below entry minimum"] if n2 else n2
                notes += n2
            c["smart_money_adj"] = sm_adj
            c["social_buzz_adj"] = sb_adj
            c["signal_adj"] = round(sm_adj + sb_adj, 2)
            c["signal_notes"] = notes
            if c["signal_adj"]:
                c["score"] = round(fnum(c.get("score")) + c["signal_adj"], 2)
            n_sm += 1 if sm_adj else 0
            n_sb += 1 if sb_adj else 0
        summary["smart_money"] = f"{n_sm} candidate(s) adjusted" if sm.get("enabled", True) else "off"
        summary["social_buzz"] = f"{n_sb} candidate(s) adjusted" if sb.get("enabled", True) else "off"
        cands.sort(key=lambda c: (c["qualifies"], c["score"]), reverse=True)
    except Exception as e:  # signals are optional: never break a scan
        print(f"  [warn] signal scoring skipped: {type(e).__name__}: {e}", file=sys.stderr)
    if verbose:
        print("Signals (ranking only, never bypass safety/filters): "
              f"smart-money/whale-flow {summary['smart_money']} [GeckoTerminal pool stats {summary['gecko_pool_stats']}, "
              f"trades {summary['gecko_trades']}] | social buzz {summary['social_buzz']} "
              f"[DexScreener boosts {summary['ds_boosts']}; X buzz cache {summary['x_buzz']}]")
    return summary


def signal_line(c: dict) -> str | None:
    if not c.get("signal_notes") and not c.get("signal_adj"):
        return None
    return (f"Signals: total {fnum(c.get('signal_adj')):+.1f} (smart-money/whale {fnum(c.get('smart_money_adj')):+.1f}, "
            f"social buzz {fnum(c.get('social_buzz_adj')):+.1f})"
            + (" | " + "; ".join(c.get("signal_notes") or []) if c.get("signal_notes") else ""))


def print_signal_status(cfg: dict) -> None:
    sm, sb = smart_money_cfg(cfg), social_buzz_cfg(cfg)
    xb = load_x_buzz_cache(cfg)
    tw = tracked_wallet_set(cfg)
    print(f"Signals: smart-money/whale-flow {'on' if sm.get('enabled', True) else 'off'} "
          f"(max +{fnum(sm['max_bonus']):g}/{fnum(sm['max_penalty']):g}-, {len(tw)} tracked wallet(s)) | "
          f"social buzz {'on' if sb.get('enabled', True) else 'off'} (max +{fnum(sb['max_bonus']):g}) | "
          f"X buzz cache: {xb['status']}, {xb['fresh']} fresh / {xb['stale']} expired (TTL {xb['ttl_minutes']:g} min)")


def cmd_update_x_buzz(cfg, args):
    """Merge X buzz entries into x_buzz_cache.json (atomic write). Input: JSON file (--file) or stdin."""
    try:
        raw = open(args.file).read() if args.file else sys.stdin.read()
        data = json.loads(raw)
    except Exception as e:
        print(f"update-x-buzz: could not read JSON input: {e}", file=sys.stderr)
        return 2
    default_updated = now_iso()
    if isinstance(data, dict):
        ents = data.get("entries", data.get("tokens", []))
        if isinstance(ents, dict):
            tmp = []
            for k, v in ents.items():
                if isinstance(v, dict):
                    v = dict(v)
                    if not (v.get("token_address") or v.get("token") or v.get("address") or v.get("mint")):
                        if ":" in str(k):
                            ch, tok = str(k).split(":", 1)
                            v["chain"], v["token_address"] = ch, tok
                        else:
                            v["token_address"] = k
                    tmp.append(v)
            ents = tmp
        data_updated = data.get("updated_at")
    elif isinstance(data, list):
        ents, data_updated = data, None
    else:
        print("update-x-buzz: input must be a JSON object or list", file=sys.stderr)
        return 2
    path = x_buzz_cache_path(cfg)
    existing = []
    if os.path.exists(path) and not args.replace:
        try:
            old = json.load(open(path))
            existing = old.get("entries", []) if isinstance(old, dict) else (old if isinstance(old, list) else [])
        except Exception:
            existing = []
    merged: dict = {}
    for e in existing:
        n = _norm_buzz_entry(e)
        if n:
            merged[(n["chain"], n["token_address"])] = n
    added = 0
    for e in ents if isinstance(ents, list) else []:
        n = _norm_buzz_entry(e, data_updated or default_updated)
        if not n:
            continue
        if _parse_iso(n.get("updated_at")) is None:
            n["updated_at"] = default_updated
        merged[(n["chain"], n["token_address"])] = n
        added += 1
    # drop entries older than 24h to keep the file small
    now = datetime.now().astimezone()
    keep = [n for n in merged.values()
            if (_parse_iso(n.get("updated_at")) or now) >= now - __import__("datetime").timedelta(hours=24)]
    atomic_write_json(path, {"updated_at": default_updated, "ttl_minutes": social_buzz_cfg(cfg)["x_buzz_ttl_minutes"],
                             "schema": "entries[]: {chain: solana|ethereum, token_address, symbol?, buzz_score 0-100, "
                                       "mentions?, sentiment? (positive|neutral|negative or -1..1), note?, updated_at ISO}",
                             "entries": keep})
    xb = load_x_buzz_cache(cfg)
    print(f"update-x-buzz: merged {added} entr{'y' if added == 1 else 'ies'} into {path}; "
          f"{len(keep)} stored, {xb['fresh']} fresh within TTL {xb['ttl_minutes']:g} min")
    return 0


def cmd_x_buzz_status(cfg, args):
    xb = load_x_buzz_cache(cfg)
    print(f"X buzz cache {xb['path']}: {xb['status']}, {xb['fresh']} fresh, {xb['stale']} expired/undated, "
          f"TTL {xb['ttl_minutes']:g} min")
    for (ch, tok), e in sorted(xb["entries"].items(), key=lambda kv: -kv[1]["buzz_score"]):
        print(f"  {chain_tag(ch)} {str(e.get('symbol') or '?'):<12} {tok}  buzz {e['buzz_score']:.0f}"
              + (f" mentions {e['mentions']}" if e.get("mentions") is not None else "")
              + (f" sentiment {e['sentiment']}" if e.get("sentiment") is not None else "")
              + f"  age {e['age_minutes']:.0f}m" + (f"  {e['note']}" if e.get("note") else ""))
    return 0


# --------------------------------------------------------------------------- scan funnel stats (paper observability only)
# Pure bookkeeping: records how many coins each scan looked at / rejected / passed. Never changes
# filtering, security, sizing, opening, or state. Every helper swallows its own errors.
_SCAN_FUNNEL: dict = {"active": False, "raw_feed_items": 0, "raw_pairs": 0, "evaluated": []}

_BASE_REASON_BUCKETS = {
    "liquidity": "low_liquidity", "vol24h": "low_volume_24h", "vol1h": "low_volume_1h",
    "chg1h": "weak_or_missing_1h_change", "chg1h>max": "1h_gain_above_cap", "chg24h>max": "24h_gain_above_cap",
    "buy/sell": "low_buy_sell_1h", "txns1h": "low_txns_1h", "chg5m": "falling_5m", "chg5m:n/a": "missing_5m_data",
    "buy/sell5m": "low_buy_sell_5m", "late-pump": "late_pump", "young-pair": "young_pair",
    "mc>max": "market_cap_too_high", "mc:missing": "market_cap_missing",
    "pool-age<min": "pool_age_below_min", "pool-age>max": "pool_age_above_max",
    "pool-age-unknown": "pool_age_unknown",
}


def _funnel_reset() -> None:
    try:
        _SCAN_FUNNEL.update({"active": True, "raw_feed_items": 0, "raw_pairs": 0, "evaluated": []})
    except Exception:
        pass


def _funnel_add(key: str, n) -> None:
    try:
        if _SCAN_FUNNEL.get("active"):
            _SCAN_FUNNEL[key] = int(_SCAN_FUNNEL.get(key, 0)) + int(n or 0)
    except Exception:
        pass


def _funnel_eval(c: dict, excluded: bool) -> None:
    try:
        if not _SCAN_FUNNEL.get("active"):
            return
        chain = record_chain(c)
        _SCAN_FUNNEL["evaluated"].append({
            "chain": chain,
            "pair": str(c.get("pair_address") or "").lower(),
            "token": str(c.get("token_address") or "").lower(),
            "symbol": c.get("symbol"),
            "excluded": bool(excluded),
            "base_pass": (not excluded) and bool(c.get("qualifies")),
            "base_failures": [] if excluded else list(c.get("failures") or []),
            "cand": None if excluded else c,
        })
    except Exception:
        pass


def _funnel_key(chain, pair, token) -> tuple:
    return (chain, str(pair or "").lower() or ("tok:" + str(token or "").lower()))


def build_scan_stats(cands: list, st_before: dict, st_after: dict, cfg: dict, opened: list, planned: list,
                     merge_drops: dict) -> dict:
    """Build the scan_stats dict for the TICK record. Read-only; returns {"error": ...} on failure."""
    try:
        ev = list(_SCAN_FUNNEL.get("evaluated") or [])
        # dedupe evaluated pairs
        pairs: dict = {}
        for e in ev:
            k = _funnel_key(e["chain"], e["pair"], e["token"])
            if k not in pairs:
                pairs[k] = e
        tokens = {(e["chain"], e["token"]) for e in pairs.values() if e["token"]}
        reasons: dict = {}

        def bump(d, k, n=1):
            d[k] = d.get(k, 0) + n

        base_pass = []
        rejected_base = 0
        for e in pairs.values():
            if e["excluded"]:
                rejected_base += 1
                bump(reasons, "excluded_major_stable_or_unpriced")
            elif not e["base_pass"]:
                rejected_base += 1
                for f in e["base_failures"] or ["other"]:
                    bump(reasons, _BASE_REASON_BUCKETS.get(f, str(f)))
            else:
                base_pass.append(e)

        held = {pos_key(p) for p in st_before["open_positions"]}
        held_pairs = {(record_chain(p), str(p.get("pair_address") or "").lower()) for p in st_before["open_positions"]}
        cds = active_cooldowns(st_before, cfg)
        bl = active_loss_blacklist(st_before, cfg)
        sizing_on = bool(sizing_cfg(cfg).get("enabled", True))
        security_checked = [c for c in cands if "security" in c]
        sec_rejected = 0
        conv_rejected = 0
        qualified = []
        post_shortlist_rejected = 0
        for e in base_pass:
            c = e["cand"]
            fails = list(c.get("failures") or [])
            if "security" in fails or (record_chain(c) == "ethereum" and not (c.get("security") or {}).get("passed")):
                sec_rejected += 1
                post_shortlist_rejected += 1
                continue
            if "security" not in c:
                # passed market filters but never security checked (should not happen normally)
                sec_rejected += 1
                post_shortlist_rejected += 1
                continue
            if cooldown_hit(c, cds) or "cooldown" in fails:
                bump(reasons, "reentry_cooldown")
                post_shortlist_rejected += 1
                continue
            if loss_blacklist_hit(c, bl) or "loss-blacklist" in fails:
                bump(reasons, "loss_blacklist")
                post_shortlist_rejected += 1
                continue
            if pos_key(c) in held or (record_chain(c), str(c.get("pair_address") or "").lower()) in held_pairs:
                bump(reasons, "already_open")
                post_shortlist_rejected += 1
                continue
            tier = conviction_tier(c, cfg)[0] if sizing_on else "fixed"
            if conviction_below_min(tier, cfg):
                conv_rejected += 1
                continue
            qualified.append(c)

        opened_ids = {id(c) for _, c in opened}
        planned_ids = {id(c) for _, c in planned}
        skipped: dict = {}
        not_opened = [c for c in qualified if id(c) not in opened_ids]
        # classify against the state as it was when entries were planned
        sim_cash = st_before["cash_usd"]
        sim_n = len(st_before["open_positions"])
        # account for planned opens that consumed slots/cash in plan order
        for pos, c in planned:
            if id(c) in opened_ids:
                sim_cash -= pos["cost_usd"]
                sim_n += 1
        for c in not_opened:
            if id(c) in planned_ids:
                why = merge_drops.get(id(c)) or "dropped_at_merge"
                why = {"not enough cash": "insufficient_cash", "no free slot": "max_open_positions",
                       "already held": "already_open", "unused cash below minimum position": "insufficient_cash"}.get(why, why.replace(" ", "_").replace("-", "_"))
            elif sim_n >= cfg["max_open_positions"]:
                why = "max_open_positions"
            else:
                plan = plan_position_size(c, {"cash_usd": sim_cash, "open_positions": st_before["open_positions"]}, cfg)
                if plan.get("size_usd") is None:
                    why = "insufficient_cash"
                elif all_cash_one_shot_armed(cfg, st_before) and not all_cash_tier_ok(conviction_tier(c, cfg)[0], cfg):
                    why = "all_cash_one_shot_reserved"
                else:
                    why = "not_opened_other"
            bump(skipped, why)

        return {
            "raw_pairs_fetched": int(_SCAN_FUNNEL.get("raw_pairs", 0)),
            "raw_discovery_feed_items": int(_SCAN_FUNNEL.get("raw_feed_items", 0)),
            "raw_pair_records_fetched": int(_SCAN_FUNNEL.get("raw_pairs", 0)),
            "unique_pairs_scanned": len(pairs),
            "unique_tokens_scanned": len(tokens),
            "rejected_base_total": rejected_base,
            "rejected_base_reasons": dict(sorted(reasons.items(), key=lambda kv: -kv[1])),
            "shortlisted_count": len(base_pass),
            "security_checked_count": len(security_checked),
            "security_rejected_count": sec_rejected,
            "security_rejected_incl_near_misses": sum(1 for c in security_checked if not (c.get("security") or {}).get("passed")),
            "conviction_rejected_count": conv_rejected,
            "post_shortlist_rejected_count": post_shortlist_rejected,
            "qualified_count": len(qualified),
            "opened_count": len(opened),
            "skipped_open_reasons": skipped,
            "min_conviction_tier": min_conviction_tier(cfg),
        }
    except Exception as e:  # never break the tick because of stats
        return {"error": f"{type(e).__name__}: {e}"}


# --------------------------------------------------------------------------- steady young-climber scoring (ranking) + choppy late-spike guard (paper)
# Learned from #7 HELP (1.3h old, ~$105k MC, $2.9M 1h volume, 11/11 green 5m candles) and #11 ARRAKEEN (4.6h)
# vs the 12h+ stop-outs (GOAT, WLCCC, SKYNETCAT, 2027) bought into wide spike candles.
# Bonuses/penalties only change the ranking score. The ONLY new rejection is choppy_late_spike:
# pool older than late_age_hours AND latest 5m candle high-low range above wide_candle_range_pct.
# 5m OHLCV is fetched from GeckoTerminal only for candidates that already pass every hard filter.
# Any fetch error / timeout / rate limit => candle metrics unavailable, 0 candle adjustment, candidate kept.
STEADY_CLIMBER_DEFAULTS = {
    "enabled": True,
    "fetch_ohlcv": True,
    "ohlcv_limit": 15,
    "recent_candles": 12,
    "min_candles_for_metrics": 3,
    "request_timeout_seconds": 5.0,
    "max_ohlcv_fetches_per_scan": 12,
    "young_min_age_hours": 0.5,
    "young_max_age_hours": 6.0,
    "young_max_market_cap_usd": 200000.0,
    "min_volume_1h_to_liquidity": 5.0,
    "steady_min_green_ratio": 0.75,
    "steady_max_pullback_pct": 5.0,
    "setup_bonus": 6.0,
    "steady_candles_bonus": 9.0,
    "late_age_hours": 12.0,
    "late_age_penalty": 10.0,
    "wide_candle_range_pct": 25.0,
    "wide_candle_penalty": 12.0,
    "reject_choppy_late_spike": True,
}
_CANDLE_METRIC_KEYS = ("green_5m_ratio", "max_5m_range_pct", "latest_5m_range_pct", "max_5m_pullback_pct",
                       "candles_5m_count")


def steady_climber_cfg(cfg: dict) -> dict:
    s = dict(STEADY_CLIMBER_DEFAULTS)
    s.update({k: v for k, v in (cfg.get("steady_climber_scoring") or {}).items() if k in STEADY_CLIMBER_DEFAULTS})
    return s


def fetch_gecko_5m_ohlcv(chain: str, pool, cfg: dict):
    """Recent 5-minute OHLCV candles for one pool, oldest first: [(ts, o, h, l, c)]. None on any failure."""
    net = GECKO_NETWORK.get(chain)
    if not net or not pool:
        return None
    s = steady_climber_cfg(cfg)
    timeout = max(1.0, fnum(s.get("request_timeout_seconds"), 5.0))
    limit = max(3, int(fnum(s.get("ohlcv_limit"), 15)))
    url = (f"https://api.geckoterminal.com/api/v2/networks/{net}/pools/"
           f"{urllib.parse.quote(str(pool), safe='')}/ohlcv/minute?aggregate=5&limit={limit}&currency=usd")
    try:
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        rows = (((data or {}).get("data") or {}).get("attributes") or {}).get("ohlcv_list")
        if not isinstance(rows, list):
            return None
        out = []
        for r in rows:
            if not isinstance(r, (list, tuple)) or len(r) < 5:
                continue
            try:
                ts, o, h, l, c = (float(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]))
            except (TypeError, ValueError):
                continue
            if not all(math.isfinite(x) for x in (ts, o, h, l, c)) or min(o, h, l, c) <= 0:
                continue
            out.append((ts, o, h, l, c))
        out.sort(key=lambda x: x[0])
        return out or None
    except Exception:
        return None


def candle_metrics_5m(candles, recent: int = 12):
    """Metrics over the last `recent` 5m candles (input oldest first)."""
    if not candles:
        return None
    cs = list(candles)[-max(2, int(recent)):]
    n = len(cs)
    green = sum(1 for x in cs if x[4] >= x[1])
    ranges = [(x[2] - x[3]) / x[3] * 100.0 for x in cs if x[3] > 0]
    pullbacks = [0.0]
    for prev, cur in zip(cs, cs[1:]):
        if prev[4] > 0 and cur[4] < prev[4]:
            pullbacks.append((prev[4] - cur[4]) / prev[4] * 100.0)
    return {
        "candles_5m_count": n,
        "green_5m_ratio": round(green / n, 3) if n else None,
        "max_5m_range_pct": round(max(ranges), 2) if ranges else None,
        "latest_5m_range_pct": round(ranges[-1], 2) if ranges else None,
        "max_5m_pullback_pct": round(max(pullbacks), 2),
    }


def evaluate_steady_climber(c: dict, cfg: dict, metrics) -> dict:
    """Pure scoring: adjustments/flags for one candidate."""
    s = steady_climber_cfg(cfg)
    age = c.get("pool_age_hours")
    if age is None:
        age = candidate_pool_age_hours(c)[0]
    mc = c.get("market_cap")
    liq = fnum(c.get("liquidity_usd"))
    vol1 = fnum(c.get("volume_1h_usd"))
    turnover = vol1 / liq if liq > 0 else 0.0
    try:
        age = None if age is None else float(age)
    except (TypeError, ValueError):
        age = None
    try:
        mc = None if mc is None else float(mc)
    except (TypeError, ValueError):
        mc = None
    setup = (age is not None and fnum(s["young_min_age_hours"]) <= age <= fnum(s["young_max_age_hours"])
             and mc is not None and 0 < mc <= fnum(s["young_max_market_cap_usd"])
             and turnover >= fnum(s["min_volume_1h_to_liquidity"]))
    enough = bool(metrics) and int(metrics.get("candles_5m_count") or 0) >= int(fnum(s["min_candles_for_metrics"], 3))
    green = metrics.get("green_5m_ratio") if enough else None
    pull = metrics.get("max_5m_pullback_pct") if enough else None
    latest_range = metrics.get("latest_5m_range_pct") if metrics else None
    steady_candles = (green is not None and pull is not None
                      and green + 1e-9 >= fnum(s["steady_min_green_ratio"])
                      and pull <= fnum(s["steady_max_pullback_pct"]) + 1e-9)
    late = age is not None and age > fnum(s["late_age_hours"])
    wide = latest_range is not None and latest_range > fnum(s["wide_candle_range_pct"])
    adj = 0.0
    notes = []
    if setup:
        adj += fnum(s["setup_bonus"])
        notes.append(f"young-climber setup +{fnum(s['setup_bonus']):g}")
        if steady_candles:
            adj += fnum(s["steady_candles_bonus"])
            notes.append(f"steady 5m candles +{fnum(s['steady_candles_bonus']):g}")
    if late:
        adj -= fnum(s["late_age_penalty"])
        notes.append(f"late pool >{fnum(s['late_age_hours']):g}h -{fnum(s['late_age_penalty']):g}")
    if wide:
        adj -= fnum(s["wide_candle_penalty"])
        notes.append(f"wide 5m candle {latest_range:.1f}% -{fnum(s['wide_candle_penalty']):g}")
    return {
        "young_climber_setup": bool(setup),
        "steady_candles": bool(steady_candles),
        "steady_climber": bool(setup and steady_candles),
        "late_pool": bool(late),
        "wide_5m_candle": bool(wide),
        "choppy_late_spike": bool(late and wide),
        "candle_adj": round(adj, 2),
        "candle_notes": notes,
    }


def apply_steady_climber_scoring(cands: list, cfg: dict, verbose=True, fetcher=None) -> dict:
    """Apply steady-climber bonuses / late-spike penalties to candidates that pass the hard filters."""
    summary = {"checked": 0, "fetched": 0, "unavailable": 0, "steady": 0, "rejected": 0}
    s = steady_climber_cfg(cfg)
    for c in cands:
        for k in _CANDLE_METRIC_KEYS:
            c.setdefault(k, None)
        c["steady_climber"] = False
        c["choppy_late_spike"] = False
        c["candle_adj"] = 0.0
    if not s.get("enabled", True) or not cands:
        return summary
    fetch = fetcher or fetch_gecko_5m_ohlcv
    try:
        targets = sorted([c for c in cands if c.get("qualifies")], key=lambda c: fnum(c.get("score")), reverse=True)
        cap = max(0, int(fnum(s.get("max_ohlcv_fetches_per_scan"), 12)))
        consecutive_fail = 0
        for i, c in enumerate(targets):
            summary["checked"] += 1
            metrics = None
            if s.get("fetch_ohlcv", True) and i < cap and consecutive_fail < 3 and c.get("pair_address"):
                try:
                    candles = fetch(record_chain(c), c.get("pair_address"), cfg)
                except Exception:
                    candles = None
                if candles:
                    summary["fetched"] += 1
                    consecutive_fail = 0
                    metrics = candle_metrics_5m(candles, int(fnum(s.get("recent_candles"), 12)))
                else:
                    summary["unavailable"] += 1
                    consecutive_fail += 1
            res = evaluate_steady_climber(c, cfg, metrics)
            if metrics:
                for k in _CANDLE_METRIC_KEYS:
                    c[k] = metrics.get(k)
            c["steady_climber"] = res["steady_climber"]
            c["choppy_late_spike"] = res["choppy_late_spike"]
            c["young_climber_setup"] = res["young_climber_setup"]
            c["candle_adj"] = res["candle_adj"]
            c["candle_notes"] = res["candle_notes"]
            if res["candle_adj"]:
                c["score"] = round(fnum(c.get("score")) + res["candle_adj"], 2)
            if res["steady_climber"]:
                summary["steady"] += 1
            if res["choppy_late_spike"] and s.get("reject_choppy_late_spike", True) and c.get("qualifies"):
                c["qualifies"] = False
                c["failures"] = list(c.get("failures") or []) + ["choppy_late_spike"]
                summary["rejected"] += 1
                if verbose:
                    print(f"  SKIPPED {chain_tag(record_chain(c))} {c.get('symbol')} (choppy_late_spike): pool "
                          f"{fmt_age(c.get('pool_age_hours'))} old > {fnum(s['late_age_hours']):g}h and latest 5m candle range "
                          f"{fnum(c.get('latest_5m_range_pct')):.1f}% > {fnum(s['wide_candle_range_pct']):g}%")
        cands.sort(key=lambda c: (c["qualifies"], c["score"]), reverse=True)
    except Exception as e:  # never break a scan
        print(f"  [warn] steady-climber scoring skipped: {type(e).__name__}: {e}", file=sys.stderr)
    if verbose and summary["checked"]:
        print(f"Steady-climber scoring: {summary['checked']} passing candidate(s), 5m candles for {summary['fetched']} "
              f"({summary['unavailable']} unavailable), {summary['steady']} steady climber(s), "
              f"{summary['rejected']} rejected as choppy_late_spike")
    return summary



def scan_market(cfg: dict, verbose=True) -> list:
    _funnel_reset()
    chains = enabled_chains(cfg)
    out = scan_solana_market(cfg, verbose=verbose) if "solana" in chains else []
    if "ethereum" in chains:
        out = out + scan_ethereum_market(cfg, verbose=verbose)
    out.sort(key=lambda c: (c["qualifies"], c["score"]), reverse=True)
    apply_signal_boosts(out, cfg, verbose=verbose)
    apply_steady_climber_scoring(out, cfg, verbose=verbose)
    return out


def scan_ethereum_market(cfg: dict, verbose=True) -> list:
    try:
        addrs, tags = discover_ethereum_token_addresses(cfg, verbose=verbose)
    except Exception as e:  # never let Ethereum discovery break the Solana scan
        print(f"  [warn] ethereum discovery failed: {e}", file=sys.stderr)
        return []
    if not addrs:
        return []
    pairs = fetch_pairs_for_tokens(addrs, chain="ethereum")
    best = best_pairs_by_token(pairs, wanted=set(addrs), chain="ethereum")
    if verbose:
        print(f"Pair data [ETH]: {len(pairs)} pairs fetched, {len(best)} tokens with an Ethereum pair")
    out = []
    excluded = 0
    for a, p in best.items():
        c = normalize(p)
        c["chain"] = "ethereum"
        attach_gecko_pool_created(c)
        if is_excluded(c, cfg):
            excluded += 1
            _funnel_eval(c, True)
            continue
        c["feeds"] = tags.get(c["token_address"], set()) | tags.get(a, set())
        c["failures"] = filter_failures(c, cfg)
        c["qualifies"] = not c["failures"]
        c["score"] = score(c, cfg)
        _funnel_eval(c, False)
        out.append(c)
    if verbose:
        print(f"Excluded [ETH] {excluded} stables/WETH/WBTC/LST/unpriced tokens; "
              f"{sum(c['qualifies'] for c in out)} of {len(out)} remaining Ethereum tokens pass all entry filters")
    return out


def scan_solana_market(cfg: dict, verbose=True) -> list:
    addrs, tags = discover_token_addresses(cfg, verbose=verbose)
    if not addrs:
        return []
    pairs = fetch_pairs_for_tokens(addrs)
    best = best_pairs_by_token(pairs, wanted=set(addrs))
    if verbose:
        print(f"Pair data: {len(pairs)} pairs fetched, {len(best)} tokens with a Solana pair")
    out = []
    excluded = 0
    seen_tokens: set = set()
    for p in best.values():
        c = normalize(p)
        c["chain"] = "solana"
        attach_gecko_pool_created(c)
        if is_excluded(c, cfg):
            excluded += 1
            _funnel_eval(c, True)
            continue
        if c["token_address"] not in seen_tokens:
            seen_tokens.add(c["token_address"])
        c["feeds"] = tags.get(c["token_address"], set())
        c["failures"] = filter_failures(c, cfg)
        c["qualifies"] = not c["failures"]
        c["score"] = score(c, cfg)
        _funnel_eval(c, False)
        out.append(c)
    if verbose:
        young = sum(1 for c in out if c["pair_age_hours"] is not None and c["pair_age_hours"] <= 72)
        trend = sum(1 for c in out if c["feeds"] & (TRENDING_LABELS | NEW_LABELS))
        boosted = sum(1 for c in out if c["early_bonus"] > 0)
        print(f"Early/trending: {young} pairs <= 72h old, {trend} tokens seen on trending/new feeds, "
              f"{boosted} received an early/trending score boost")
        print(f"Excluded {excluded} majors/stables/unpriced tokens; "
              f"{sum(c['qualifies'] for c in out)} of {len(out)} remaining pass all entry filters")
    out.sort(key=lambda c: (c["qualifies"], c["score"]), reverse=True)
    return out


# --------------------------------------------------------------------------- security / holder / cluster checks

# --------------------------------------------------------------------------- Ethereum ERC-20 safety (GoPlus Security API)
GOPLUS_ETH = "https://api.gopluslabs.io/api/v1/token_security/1?contract_addresses="

GOPLUS_DEFAULTS = {
    "enabled": True,
    "timeout_seconds": 8.0,
    "max_tax": 0.05,
    "min_lp_locked_or_burned_pct": 50.0,
    "reject_if_lp_holders_missing": False,
    "max_eoa_holder_pct": 40.0,
    "shortlist_max": 15,
}

# GoPlus flag -> reject when == "1"
GOPLUS_REJECT_FLAGS = {
    "is_honeypot": "honeypot",
    "honeypot_with_same_creator": "creator made honeypots",
    "cannot_sell_all": "cannot sell all",
    "cannot_buy": "cannot buy",
    "slippage_modifiable": "tax/slippage modifiable",
    "personal_slippage_modifiable": "personal slippage modifiable",
    "is_mintable": "mintable",
    "hidden_owner": "hidden owner",
    "owner_change_balance": "owner can change balances",
    "selfdestruct": "selfdestruct",
    "transfer_pausable": "transfers pausable",
    "is_proxy": "proxy contract",
    "external_call": "external call in transfer",
    "can_take_back_ownership": "ownership can be reclaimed",
}

ETH_DEAD_ADDRESSES = {
    ETH_ZERO,
    "0x000000000000000000000000000000000000dead",
    "0x0000000000000000000000000000000000000001",
    "0x0000000000000000000000000000000000000002",
    "0xdead000000000000000042069420694206942069",
}
LP_LOCKER_TAGS = ("dead", "burn", "lock", "uncx", "unicrypt", "team finance", "pinksale", "pinklock", "mudra",
                  "trustswap", "onlymo", "gempad", "flokifi", "blackhole")


def goplus_cfg(cfg: dict) -> dict:
    g = dict(GOPLUS_DEFAULTS)
    g.update({k: v for k, v in (cfg.get("goplus_ethereum") or {}).items() if k in GOPLUS_DEFAULTS})
    return g


def _flag(v) -> str | None:
    if v is None:
        return None
    return str(v).strip()


def _pct_fraction(v) -> float | None:
    if v is None or v == "":
        return None
    try:
        x = float(v)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError):
        return None


def parse_goplus_token(addr: str, resp, g: dict | None = None, pair_address: str | None = None) -> dict:
    """Evaluate a GoPlus token_security response for one Ethereum token. Fails closed on missing/invalid data."""
    g = dict(GOPLUS_DEFAULTS) if g is None else g
    addr = str(addr).lower()
    out = {"available": False, "source": "goplus", "rejects": [], "warnings": [], "flags": {}}
    if not isinstance(resp, dict):
        out["rejects"].append("goplus: no/invalid response (fail closed)")
        out["passed"] = False
        return out
    if str(resp.get("code")) != "1":
        out["rejects"].append(f"goplus error code {resp.get('code')} {resp.get('message') or ''} (fail closed)".strip())
        out["passed"] = False
        return out
    result = resp.get("result")
    info = None
    if isinstance(result, dict):
        for k, v in result.items():
            if str(k).lower() == addr and isinstance(v, dict):
                info = v
                break
    if not info:
        out["rejects"].append("goplus: empty result for token (fail closed)")
        out["passed"] = False
        return out
    out["available"] = True
    rejects, warns = out["rejects"], out["warnings"]

    # honeypot status is mandatory: unknown -> fail closed
    hp = _flag(info.get("is_honeypot"))
    if hp not in ("0", "1"):
        rejects.append("goplus: honeypot status unknown (fail closed)")
    # verified source is mandatory
    src = _flag(info.get("is_open_source"))
    if src != "1":
        rejects.append("unverified contract (is_open_source != 1)" if src == "0" else "goplus: source verification unknown (fail closed)")
    for key, label in GOPLUS_REJECT_FLAGS.items():
        f = _flag(info.get(key))
        out["flags"][key] = f
        if f == "1":
            rejects.append(label)
    out["flags"]["is_honeypot"] = hp
    out["flags"]["is_open_source"] = src
    max_tax = fnum(g.get("max_tax"), 0.05)
    for key in ("buy_tax", "sell_tax", "transfer_tax"):
        raw = info.get(key)
        tax = _pct_fraction(raw)
        out["flags"][key] = raw
        if tax is None:
            # transfer_tax is not always simulated by GoPlus; only judge it when reported.
            # buy/sell tax unknown -> fail closed.
            if key == "transfer_tax":
                if raw not in (None, ""):
                    rejects.append("goplus: transfer_tax unparseable (fail closed)")
            else:
                rejects.append(f"goplus: {key} unknown (fail closed)")
        elif tax > max_tax + 1e-12:
            rejects.append(f"{key} {tax * 100:.1f}% > {max_tax * 100:g}%")

    # LP locked / burned (when reported)
    lp_holders = info.get("lp_holders")
    lp_locked = None
    dex_pairs = {str(d.get("pair") or "").lower() for d in (info.get("dex") or []) if isinstance(d, dict)}
    if pair_address:
        dex_pairs.add(str(pair_address).lower())
    if isinstance(lp_holders, list) and lp_holders:
        lp_locked = 0.0
        for h in lp_holders:
            if not isinstance(h, dict):
                continue
            ha = str(h.get("address") or "").lower()
            tag = str(h.get("tag") or "").lower()
            pct = _pct_fraction(h.get("percent")) or 0.0
            burned_or_locked = (_flag(h.get("is_locked")) == "1" or ha in ETH_DEAD_ADDRESSES
                                or any(t in tag for t in LP_LOCKER_TAGS))
            if burned_or_locked:
                lp_locked += pct
            elif isinstance(h.get("NFT_list"), list):
                for nft in h["NFT_list"]:
                    if isinstance(nft, dict) and _flag(nft.get("is_locked")) == "1":
                        lp_locked += _pct_fraction(nft.get("NFT_percentage")) or 0.0
        lp_locked = round(min(lp_locked, 1.0) * 100.0, 2)
        min_lp = fnum(g.get("min_lp_locked_or_burned_pct"), 50.0)
        if lp_locked < min_lp:
            rejects.append(f"LP locked/burned {lp_locked:.1f}% < {min_lp:g}%")
    else:
        (rejects if g.get("reject_if_lp_holders_missing") else warns).append("goplus: LP holders not reported")
    out["lp_locked_or_burned_pct"] = lp_locked

    # holder concentration: only non-contract, untagged, non-burn, non-LP-pair wallets count
    holders = info.get("holders")
    top_eoa, top_eoa_addr = None, None
    if isinstance(holders, list) and holders:
        top_eoa = 0.0
        for h in holders:
            if not isinstance(h, dict):
                continue
            ha = str(h.get("address") or "").lower()
            tag = str(h.get("tag") or "").strip()
            if _flag(h.get("is_contract")) == "1" or tag or ha in ETH_DEAD_ADDRESSES or ha in dex_pairs \
                    or ha == addr or _flag(h.get("is_locked")) == "1":
                continue
            pct = (_pct_fraction(h.get("percent")) or 0.0) * 100.0
            if pct > top_eoa:
                top_eoa, top_eoa_addr = pct, ha
        top_eoa = round(top_eoa, 2)
        max_eoa = fnum(g.get("max_eoa_holder_pct"), 40.0)
        if top_eoa > max_eoa:
            rejects.append(f"top wallet holder {top_eoa:.1f}% > {max_eoa:g}% ({top_eoa_addr})")
    else:
        warns.append("goplus: holders not reported")
    out["top_eoa_holder_pct"] = top_eoa
    out["holder_count"] = info.get("holder_count")
    out["token_symbol"] = info.get("token_symbol")
    out["owner_address"] = info.get("owner_address")
    out["passed"] = not rejects
    return out


def check_goplus(addr: str, cfg: dict, pair_address: str | None = None) -> dict:
    g = goplus_cfg(cfg)
    addr = str(addr).lower()
    last_err = None
    for attempt in range(2):
        d, err = fetch_json(GOPLUS_ETH + addr, timeout=fnum(g.get("timeout_seconds"), 8.0))
        if isinstance(d, dict) and str(d.get("code")) == "1":
            return parse_goplus_token(addr, d, g, pair_address)
        last_err = err or (f"code {d.get('code')} {d.get('message')}" if isinstance(d, dict) else "bad response")
        if isinstance(d, dict) and d.get("result") in ({}, None) and str(d.get("code")) == "1":
            break
        time.sleep(1.0 + attempt)
    res = parse_goplus_token(addr, d if isinstance(d, dict) else None, g, pair_address)
    if not res["available"] and last_err:
        res["error"] = last_err
    return res


def evaluate_security_ethereum(c: dict, cfg: dict) -> dict:
    addr = str(c["token_address"]).lower()
    gp = check_goplus(addr, cfg, c.get("pair_address"))
    links = {
        "dexscreener": c.get("url") or dex_pair_url("ethereum", c.get("pair_address") or addr),
        "goplus": f"https://gopluslabs.io/token-security/1/{addr}",
        "etherscan": f"https://etherscan.io/token/{addr}",
    }
    return {
        "checked_at": now_iso(),
        "chain": "ethereum",
        "links": links,
        "goplus": gp,
        "rejects": list(gp["rejects"]),
        "warnings": list(gp["warnings"]),
        "passed": bool(gp["passed"]),
        "score_adjustment": 0.0,
    }


SECURITY_DEFAULTS = {
    "enabled": True,
    "shortlist_max": 8,
    "scan_check_top_n": 5,
    "request_timeout_seconds": 8.0,
    "parallel_workers": 4,
    "rugcheck_enabled": True,
    "rugcheck_max_score_normalised": 60.0,
    "rugcheck_reject_danger_risks": True,
    "rugcheck_reject_warn_risks": True,
    "rugcheck_reject_mint_authority": True,
    "rugcheck_reject_freeze_authority": True,
    "rugcheck_min_lp_locked_pct": 0.0,
    "rugcheck_max_insider_network_pct": None,
    "reject_if_rugcheck_unavailable": False,
    "holder_check_enabled": True,
    "max_top10_holder_pct": 50.0,
    "max_top_holder_pct": 20.0,
    "solana_rpc_urls": ["https://api.mainnet-beta.solana.com"],
    "bubblemaps_enabled": True,
    "bubblemaps_min_score": None,
    "bubblemaps_max_bundles_pct": None,
    "bubblemaps_score_weight": 0.1,
    "birdeye_enabled": True,
}
BURN_ADDRESSES = {"11111111111111111111111111111111", "1nc1nerator11111111111111111111111111111111"}


def sec_cfg(cfg: dict) -> dict:
    s = dict(SECURITY_DEFAULTS)
    s.update(cfg.get("security_checks") or {})
    return s


def source_links(mint: str, dex_url: str | None = None) -> dict:
    return {
        "dexscreener": dex_url or f"https://dexscreener.com/solana/{mint}",
        "birdeye": f"https://birdeye.so/token/{mint}?chain=solana",
        "rugcheck": f"https://rugcheck.xyz/tokens/{mint}",
        "solscan": f"https://solscan.io/token/{mint}",
        "bubblemaps": f"https://app.bubblemaps.io/sol/token/{mint}",
    }


def fetch_json(url: str, headers: dict | None = None, timeout: float = 8.0, body: dict | None = None):
    """Single-attempt JSON request with a hard timeout. Returns (data, error_string)."""
    h = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    h.update(headers or {})
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        h["Content-Type"] = "application/json"
    try:
        req = urllib.request.Request(url, data=data, headers=h)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8")), None
    except urllib.error.HTTPError as e:
        return None, f"HTTP {e.code}"
    except Exception as e:  # timeouts, DNS, bad JSON
        return None, type(e).__name__ + (f": {e}" if str(e) else "")


# ---- RugCheck
def check_rugcheck(mint: str, pair: str | None, s: dict) -> dict:
    t = s["request_timeout_seconds"]
    out = {"available": False}
    d, err = fetch_json(f"https://api.rugcheck.xyz/v1/tokens/{mint}/report", timeout=t)
    if not isinstance(d, dict):
        summ, err2 = fetch_json(f"https://api.rugcheck.xyz/v1/tokens/{mint}/report/summary", timeout=t)
        if not isinstance(summ, dict):
            out["error"] = err or err2
            return out
        d = summ
        out["partial"] = True
    risks = d.get("risks") or []
    token = d.get("token") or {}
    mint_auth = d.get("mintAuthority", token.get("mintAuthority"))
    freeze_auth = d.get("freezeAuthority", token.get("freezeAuthority"))
    lp_pct = None
    markets = d.get("markets") or []
    chosen = None
    for mk in markets:
        if pair and mk.get("pubkey") == pair:
            chosen = mk
            break
    if chosen is None and markets:
        chosen = max(markets, key=lambda mk: fnum((mk.get("lp") or {}).get("lpLockedUSD")) +
                     fnum((mk.get("lp") or {}).get("quoteUSD")))
    if chosen is not None:
        lp_pct = (chosen.get("lp") or {}).get("lpLockedPct")
    summ, _ = fetch_json(f"https://api.rugcheck.xyz/v1/tokens/{mint}/report/summary", timeout=t)
    if isinstance(summ, dict) and summ.get("lpLockedPct") is not None:
        lp_pct = summ.get("lpLockedPct")          # aggregate across pools
        if not risks and summ.get("risks"):
            risks = summ["risks"]
    elif lp_pct is None:
        lp_pct = d.get("lpLockedPct")
    out.update({
        "available": True,
        "score": d.get("score"),
        "score_normalised": d.get("score_normalised"),
        "rugged": d.get("rugged"),
        "risks": [{"name": r.get("name"), "level": r.get("level"), "value": r.get("value")} for r in risks],
        "risk_levels": sorted({(r.get("level") or "").lower() for r in risks}),
        "mint_authority_active": bool(mint_auth),
        "freeze_authority_active": bool(freeze_auth),
        "lp_locked_pct": None if lp_pct is None else round(fnum(lp_pct), 2),
        "lp_market": chosen.get("marketType") if chosen else None,
        "total_holders": d.get("totalHolders"),
        "insiders_detected": d.get("graphInsidersDetected"),
        "launchpad": (d.get("launchpad") or {}).get("name") if isinstance(d.get("launchpad"), dict) else None,
    })
    ins = d.get("insiderNetworks") or []
    supply = fnum(token.get("supply"))
    if ins and supply > 0:
        out["insider_network_holding_pct"] = round(sum(fnum(n.get("currentHolding")) for n in ins) / supply * 100, 2)
    # holder list (used as fallback for concentration when RPC is unavailable)
    known = d.get("knownAccounts") or {}
    pool_ids = {mk.get("pubkey") for mk in markets}
    holders = []
    for h in d.get("topHolders") or []:
        owner, addr = h.get("owner"), h.get("address")
        k = known.get(owner) or known.get(addr) or {}
        is_pool = owner in pool_ids or addr in pool_ids or (k.get("type") or "").upper() in {"AMM", "LOCKER", "VAULT"}
        if is_pool or owner in BURN_ADDRESSES or addr in BURN_ADDRESSES:
            continue
        holders.append(fnum(h.get("pct")))
    if holders:
        holders.sort(reverse=True)
        out["_holders_ex_pools"] = holders
    return out


# ---- Holders: Solscan Pro (key) -> RugCheck top holders (pools excluded) + Solana public RPC
def _conc(pcts: list) -> dict:
    pcts = sorted(pcts, reverse=True)
    return {"top_holder_pct": round(pcts[0], 2) if pcts else None,
            "top10_holder_pct": round(sum(pcts[:10]), 2) if pcts else None}


def rpc_largest_accounts(mint: str, s: dict):
    """Zero-key Solana RPC: getTokenSupply + getTokenLargestAccounts. Returns (result, notes)."""
    t = s["request_timeout_seconds"]
    notes = []
    for rpc in s.get("solana_rpc_urls") or []:
        host = urllib.parse.urlparse(rpc).netloc
        sup, err1 = fetch_json(rpc, timeout=t, body={"jsonrpc": "2.0", "id": 1, "method": "getTokenSupply", "params": [mint]})
        top, err2 = fetch_json(rpc, timeout=t, body={"jsonrpc": "2.0", "id": 1, "method": "getTokenLargestAccounts", "params": [mint]})
        try:
            supply = fnum(sup["result"]["value"]["uiAmount"])
            accts = top["result"]["value"]
        except Exception:
            e = err2 or ((top or {}).get("error") or {}).get("message") if isinstance(top, dict) else err2
            notes.append(f"rpc {host}: {e or err1 or 'bad response'}")
            continue
        if supply <= 0 or not accts:
            notes.append(f"rpc {host}: empty result")
            continue
        pcts = [fnum(a.get("uiAmount")) / supply * 100 for a in accts]
        return {"accounts_counted": len(pcts), **_conc(pcts)}, notes
    return None, notes


def check_holders(mint: str, pair: str | None, rug: dict, s: dict) -> dict:
    """Holder concentration. Gate figures prefer pool-excluded holder wallets."""
    t = s["request_timeout_seconds"]
    notes = []
    out = {"available": False, "source": None}

    key = os.environ.get("SOLSCAN_API_KEY")
    if key:
        d, err = fetch_json(f"https://pro-api.solscan.io/v2.0/token/holders?address={mint}&page=1&page_size=40",
                            headers={"token": key}, timeout=t)
        data = (d or {}).get("data") if isinstance(d, dict) else None
        items = (data or {}).get("items") if isinstance(data, dict) else None
        supply, _ = fetch_json_rpc_supply(mint, s) if items else (None, None)
        if items and supply:
            pcts = [fnum(it.get("amount")) / (10 ** int(fnum(it.get("decimals")))) / supply * 100
                    for it in items if it.get("owner") not in BURN_ADDRESSES and it.get("owner") != pair]
            out = {"available": True, "source": "solscan", "accounts_counted": len(pcts), **_conc(pcts)}
        else:
            notes.append(f"solscan: {err or 'no data'}")
    else:
        notes.append("solscan: no SOLSCAN_API_KEY")

    rpc_res, rpc_notes = rpc_largest_accounts(mint, s)
    notes += rpc_notes
    if rpc_res:
        out["rpc_largest_accounts_raw"] = rpc_res   # includes pool vaults

    ex = rug.get("_holders_ex_pools")
    if ex:
        out["rugcheck_ex_pools"] = {"accounts_counted": len(ex), **_conc(ex)}

    if not out["available"]:
        if ex:
            out.update({"available": True, "source": "rugcheck top holders (pools/lockers excluded)",
                        "accounts_counted": len(ex), **_conc(ex)})
        elif rpc_res:
            out.update({"available": True, "source": "solana-rpc largest accounts (incl. pool vaults)",
                        "accounts_counted": rpc_res["accounts_counted"],
                        "top_holder_pct": rpc_res["top_holder_pct"], "top10_holder_pct": rpc_res["top10_holder_pct"]})
    out["notes"] = notes
    return out


def fetch_json_rpc_supply(mint: str, s: dict):
    for rpc in s.get("solana_rpc_urls") or []:
        d, err = fetch_json(rpc, timeout=s["request_timeout_seconds"],
                            body={"jsonrpc": "2.0", "id": 1, "method": "getTokenSupply", "params": [mint]})
        try:
            return fnum(d["result"]["value"]["uiAmount"]), None
        except Exception:
            last = err
    return None, "supply unavailable"


# ---- Bubblemaps
def check_bubblemaps(mint: str, s: dict) -> dict:
    key = os.environ.get("BUBBLEMAPS_API_KEY")
    if not s.get("bubblemaps_enabled", True):
        return {"available": False, "status": "disabled"}
    if not key:
        # public endpoints tested: api-legacy timed out / 404, api.bubblemaps.io returns 402 without a key
        return {"available": False, "status": "needs BUBBLEMAPS_API_KEY (public endpoints unavailable)"}
    d, err = fetch_json(f"https://api.bubblemaps.io/v0/tokens/metrics/solana/{mint}",
                        headers={"X-ApiKey": key}, timeout=s["request_timeout_seconds"])
    if not isinstance(d, dict):
        return {"available": False, "status": f"error {err}"}
    scores = d.get("scores") or {}
    stats = d.get("supply_stats") or {}
    pct = lambda v: None if v is None else round(fnum(v) * 100, 2)
    return {"available": True, "status": "ok",
            "bubblemaps_score": scores.get("bubblemaps_score"),
            "bundles_pct": pct(stats.get("bundles")),
            "top_10_adjusted_pct": pct(stats.get("top_10_adjusted")),
            "fresh_wallets_pct": pct(stats.get("fresh_wallets")),
            "nakamoto_coefficient": scores.get("nakamoto_coefficient")}


# ---- Birdeye
def check_birdeye(mint: str, s: dict) -> dict:
    if not s.get("birdeye_enabled", True):
        return {"available": False, "status": "disabled"}
    key = os.environ.get("BIRDEYE_API_KEY")
    if not key:
        return {"available": False, "status": "needs BIRDEYE_API_KEY (public endpoints return 401)"}
    d, err = fetch_json(f"https://public-api.birdeye.so/defi/token_overview?address={mint}",
                        headers={"X-API-KEY": key, "x-chain": "solana"}, timeout=s["request_timeout_seconds"])
    data = (d or {}).get("data") if isinstance(d, dict) else None
    if not isinstance(data, dict):
        return {"available": False, "status": f"error {err or 'no data'}"}
    keep = ("price", "liquidity", "v1hUSD", "v24hUSD", "trade1h", "buy1h", "sell1h", "uniqueWallet1h",
            "uniqueWallet24h", "holder", "priceChange1hPercent", "mc")
    return {"available": True, "status": "ok", **{k: data.get(k) for k in keep if k in data}}


def evaluate_security(c: dict, cfg: dict) -> dict:
    """Run all checks for one shortlisted candidate, apply gates, compute score adjustment."""
    if record_chain(c) == "ethereum":
        return evaluate_security_ethereum(c, cfg)
    s = sec_cfg(cfg)
    mint = c["token_address"]
    links = source_links(mint, c.get("url"))
    rug = check_rugcheck(mint, c.get("pair_address"), s) if s["rugcheck_enabled"] else {"available": False, "error": "disabled"}
    holders = check_holders(mint, c.get("pair_address"), rug, s) if s["holder_check_enabled"] else {"available": False}
    rug.pop("_holders_ex_pools", None)
    bubs = check_bubblemaps(mint, s)
    bird = check_birdeye(mint, s)

    rejects, warns = [], []
    if s["rugcheck_enabled"]:
        if not rug.get("available"):
            (rejects if s["reject_if_rugcheck_unavailable"] else warns).append("rugcheck unavailable")
        else:
            sn = rug.get("score_normalised")
            if sn is not None and fnum(sn) > s["rugcheck_max_score_normalised"]:
                rejects.append(f"rugcheck score {sn} > {s['rugcheck_max_score_normalised']:g}")
            if rug.get("rugged"):
                rejects.append("rugcheck: rugged")
            if s["rugcheck_reject_danger_risks"]:
                dangers = [r["name"] for r in rug.get("risks", []) if (r.get("level") or "").lower() == "danger"]
                if dangers:
                    rejects.append("rugcheck danger: " + ", ".join(dangers))
            if s["rugcheck_reject_mint_authority"] and rug.get("mint_authority_active"):
                rejects.append("mint authority active")
            if s["rugcheck_reject_freeze_authority"] and rug.get("freeze_authority_active"):
                rejects.append("freeze authority active")
            lp = rug.get("lp_locked_pct")
            if s["rugcheck_min_lp_locked_pct"] > 0 and lp is not None and lp < s["rugcheck_min_lp_locked_pct"]:
                rejects.append(f"LP locked {lp:.1f}% < {s['rugcheck_min_lp_locked_pct']:g}%")
            ins_max = s.get("rugcheck_max_insider_network_pct")
            ins_pct = rug.get("insider_network_holding_pct")
            if ins_max is not None and ins_pct is not None and fnum(ins_pct) > fnum(ins_max):
                rejects.append(f"insider network holds {fnum(ins_pct):.1f}% > {fnum(ins_max):g}%")
            warn_risks = [r["name"] for r in rug.get("risks", []) if (r.get("level") or "").lower() == "warn"]
            if warn_risks:
                # Soft RugCheck warnings (e.g. mutable metadata) are not hard rugs.
                # When rugcheck_reject_warn_risks is false they stay in warnings and only apply a modest score penalty.
                if s.get("rugcheck_reject_warn_risks"):
                    rejects.append("rugcheck warn: " + ", ".join(warn_risks))
                else:
                    warns.append("rugcheck warn: " + ", ".join(warn_risks))
    if s["holder_check_enabled"]:
        if holders.get("available"):
            t10, t1 = holders.get("top10_holder_pct"), holders.get("top_holder_pct")
            if t10 is not None and t10 > s["max_top10_holder_pct"]:
                rejects.append(f"top10 holders {t10:.1f}% > {s['max_top10_holder_pct']:g}%")
            if t1 is not None and t1 > s["max_top_holder_pct"]:
                rejects.append(f"top holder {t1:.1f}% > {s['max_top_holder_pct']:g}%")
        else:
            warns.append("holder data unavailable")
    adj = 0.0
    if bubs.get("available"):
        bs = bubs.get("bubblemaps_score")
        if s["bubblemaps_min_score"] is not None and bs is not None and fnum(bs) < s["bubblemaps_min_score"]:
            rejects.append(f"bubblemaps score {bs} < {s['bubblemaps_min_score']}")
        bp = bubs.get("bundles_pct")
        if s["bubblemaps_max_bundles_pct"] is not None and bp is not None and bp > s["bubblemaps_max_bundles_pct"]:
            rejects.append(f"bubblemaps bundles {bp:.1f}% > {s['bubblemaps_max_bundles_pct']:g}%")
        if bs is not None:
            adj = round((fnum(bs) - 50.0) * s["bubblemaps_score_weight"], 2)
    # Modest penalty for soft RugCheck warnings that were kept out of rejects.
    if (s["rugcheck_enabled"] and not s.get("rugcheck_reject_warn_risks")
            and any(str(w).startswith("rugcheck warn:") for w in warns)):
        adj = round(adj - 1.5, 2)

    return {
        "checked_at": now_iso(),
        "links": links,
        "rugcheck": rug,
        "holders": holders,
        "bubblemaps": bubs,
        "birdeye": bird,
        "rejects": rejects,
        "warnings": warns,
        "passed": not rejects,
        "score_adjustment": adj,
    }


def run_security_checks(cands: list, cfg: dict, extra: list | None = None, verbose=True) -> None:
    """Check shortlisted candidates only: all that pass DexScreener filters + top N rows, capped."""
    s = sec_cfg(cfg)
    if not s["enabled"]:
        for c in cands:
            if record_chain(c) == "ethereum" and c["qualifies"]:
                c["qualifies"] = False
                c["failures"] = list(c["failures"]) + ["security"]
        return
    shortlist = [c for c in cands if c["qualifies"]]
    for c in (extra or []) + cands[: s["scan_check_top_n"]]:
        if c not in shortlist:
            shortlist.append(c)
    shortlist = shortlist[: max(s["shortlist_max"], len([c for c in cands if c["qualifies"]]))]
    # Ethereum: every candidate that passed market filters must be GoPlus-verified; also verify the top
    # near-misses so scan output / calibration can see which liquid ETH tokens are safety-clean.
    eth_extra = int(goplus_cfg(cfg).get("shortlist_max", 15))
    for c in [c for c in cands if record_chain(c) == "ethereum"][:eth_extra]:
        if c not in shortlist:
            shortlist.append(c)
    if not shortlist:
        return
    t0 = time.time()
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=max(1, int(s["parallel_workers"]))) as ex:
        results = list(ex.map(lambda c: evaluate_security(c, cfg), shortlist))
    for c, r in zip(shortlist, results):
        c["security"] = r
        c["links"] = r["links"]
        if r["score_adjustment"]:
            c["score"] = round(c["score"] + r["score_adjustment"], 2)
        c["security_passed"] = r["passed"]
        if c["qualifies"] and not r["passed"]:
            c["qualifies"] = False
            c["failures"] = list(c["failures"]) + ["security"]
    for c in cands:
        c.setdefault("links", source_links(c["token_address"], c.get("url")) if record_chain(c) != "ethereum"
                     else {"dexscreener": c.get("url") or dex_pair_url("ethereum", c.get("pair_address"))})
    # fail closed: an Ethereum candidate that passed market filters but was not GoPlus-verified cannot be bought
    for c in cands:
        if record_chain(c) == "ethereum" and c["qualifies"] and "security" not in c:
            c["qualifies"] = False
            c["failures"] = list(c["failures"]) + ["security"]
            c["security"] = {"passed": False, "rejects": ["goplus: not checked (fail closed)"], "warnings": [],
                             "chain": "ethereum", "links": {"dexscreener": c.get("url")}}
    cands.sort(key=lambda c: (c["qualifies"], c["score"]), reverse=True)
    if verbose:
        nq = sum(1 for c in shortlist if c.get("security_passed"))
        n_eth = sum(1 for c in shortlist if record_chain(c) == "ethereum")
        print(f"Security checks: {len(shortlist)} shortlisted candidate(s) checked in {time.time() - t0:.1f}s "
              f"(Solana: RugCheck, holders, Bubblemaps, Birdeye; Ethereum: {n_eth} via GoPlus); {nq} passed safety gates")


def fmt_security_lines(sec: dict | None, indent="     ") -> list:
    if not sec:
        return []
    lines = []
    if sec.get("chain") == "ethereum" or "goplus" in sec:
        gp = sec.get("goplus") or {}
        if gp.get("available"):
            fl = gp.get("flags") or {}
            lp = gp.get("lp_locked_or_burned_pct")
            lines.append(f"{indent}GoPlus: honeypot {fl.get('is_honeypot')} | buy/sell tax {fl.get('buy_tax')}/{fl.get('sell_tax')}"
                         f" | mintable {fl.get('is_mintable')} | proxy {fl.get('is_proxy')} | open source {fl.get('is_open_source')}"
                         f" | LP locked/burned {'n/a' if lp is None else f'{lp:.1f}%'}"
                         f" | top wallet holder {gp.get('top_eoa_holder_pct')}% | holders {gp.get('holder_count') or 'n/a'}")
        else:
            lines.append(f"{indent}GoPlus: unavailable ({gp.get('error', 'no data')}) - fail closed")
        verdict = "PASS" if sec.get("passed") else "REJECT: " + "; ".join(sec.get("rejects") or [])
        if sec.get("warnings"):
            verdict += " | notes: " + "; ".join(sec["warnings"])
        lines.append(f"{indent}Safety: {verdict}")
        L = sec.get("links") or {}
        lines.append(f"{indent}Links: " + " | ".join(f"{k}: {v}" for k, v in L.items()))
        return lines
    rug = sec.get("rugcheck") or {}
    if rug.get("available"):
        risks = rug.get("risks") or []
        rtxt = ", ".join(f"{r['name']} ({r['level']})" for r in risks) or "no risks flagged"
        lp = rug.get("lp_locked_pct")
        lines.append(f"{indent}RugCheck: score {rug.get('score_normalised')} (norm) | mint auth {'ACTIVE' if rug.get('mint_authority_active') else 'revoked'}"
                     f" | freeze auth {'ACTIVE' if rug.get('freeze_authority_active') else 'revoked'}"
                     f" | LP locked {'n/a' if lp is None else f'{lp:.1f}%'} | holders {rug.get('total_holders') or 'n/a'} | {rtxt}")
    else:
        lines.append(f"{indent}RugCheck: unavailable ({rug.get('error', 'n/a')})")
    h = sec.get("holders") or {}
    if h.get("available"):
        extra = ""
        raw = h.get("rpc_largest_accounts_raw")
        if raw:
            extra = f" | RPC largest accounts raw (incl. pools): top {raw['top_holder_pct']}% / top10 {raw['top10_holder_pct']}%"
        else:
            rpc_note = [n for n in h.get("notes") or [] if n.startswith("rpc ")]
            if rpc_note:
                extra = f" | RPC unavailable ({rpc_note[0].split(': ', 1)[-1]})"
        lines.append(f"{indent}Holders [{h.get('source')}]: top holder {h.get('top_holder_pct')}% | top10 {h.get('top10_holder_pct')}%{extra}")
    else:
        lines.append(f"{indent}Holders: unavailable")
    b = sec.get("bubblemaps") or {}
    if b.get("available"):
        lines.append(f"{indent}Bubblemaps: score {b.get('bubblemaps_score')} | bundles {b.get('bundles_pct')}% | top10 adjusted {b.get('top_10_adjusted_pct')}%")
    else:
        lines.append(f"{indent}Bubblemaps: {b.get('status', 'unavailable')}")
    be = sec.get("birdeye") or {}
    if be.get("available"):
        lines.append(f"{indent}Birdeye: trades1h {be.get('trade1h')} | buys1h {be.get('buy1h')} | sells1h {be.get('sell1h')} | wallets1h {be.get('uniqueWallet1h')}")
    else:
        lines.append(f"{indent}Birdeye: {be.get('status', 'unavailable')}")
    verdict = "PASS" if sec.get("passed") else "REJECT: " + "; ".join(sec.get("rejects") or [])
    if sec.get("warnings"):
        verdict += " | notes: " + "; ".join(sec["warnings"])
    lines.append(f"{indent}Safety: {verdict}")
    L = sec.get("links") or {}
    lines.append(f"{indent}Links: " + " | ".join(f"{k}: {v}" for k, v in L.items()))
    return lines


def security_summary(sec: dict | None) -> dict | None:
    """Compact copy for state/logs (drops nothing important, keeps it JSON friendly)."""
    if not sec:
        return None
    return json.loads(json.dumps(sec, default=lambda o: sorted(o) if isinstance(o, set) else str(o)))


def _print_entry_rules(cfg: dict) -> None:
    m = momentum_5m_cfg(cfg)
    if m.get("enabled", True):
        print(f"5m confirmation: 5m change >= {fnum(m['min_price_change_5m_pct']):+.1f}% and "
              f"5m buy/sell >= {fnum(m['min_buy_sell_ratio_5m']):.2f} when the last 5m had trades")
    xp = paper_exit_params(cfg)
    print(f"Paper exits: SL {xp['stop_loss_pct']:+.1f}% | TP {xp['take_profit_pct']:+.1f}% | trailing arms at "
          f"+{xp['trailing_stop_activation_pct']:.1f}% and trails {xp['trailing_stop_pct']:.1f}% from peak"
          + (f" | breakeven floor: once armed, exit if net PnL would drop below "
             f"+{xp['breakeven_floor_min_net_profit_pct']:.1f}%" if xp["breakeven_floor_enabled"] else ""))


# --------------------------------------------------------------------------- display
def _print_sizing_legend(cfg: dict) -> None:
    s = sizing_cfg(cfg)
    if not s.get("enabled", True):
        print(f"Position sizing: fixed {fmt_usd(cfg['position_size_usd'])} per position (conviction sizing disabled).")
        return
    def _rng(t):
        lo, hi = t.get("min_usd"), t.get("max_usd")
        if lo is None and hi is None:
            return ""
        return f" ({fmt_usd(lo) if lo is not None else 'no floor'}-{fmt_usd(hi) if hi is not None else 'no ceiling'})"
    parts = [f"{k} {s[k]['pct_equity'] * 100:g}% of equity{_rng(s[k])}"
             for k in ("standard", "high", "top")]
    fixed_cap = fmt_usd(s["max_position_size_usd"]) if s.get("max_position_size_usd") is not None else "no fixed $ cap"
    print("Position sizing (paper, compounds with equity): " + " | ".join(parts)
          + f" | caps {fixed_cap} & {s['max_position_pct_equity'] * 100:g}% of equity"
          + f" | cash reserve {fmt_usd(s['min_cash_reserve_usd'])}, min position {fmt_usd(s['min_position_size_usd'])}")


def print_candidates(cands: list, top_n: int) -> None:
    if not cands:
        print("No candidates found.")
        return
    hdr = (f"{'#':>2} {'OK':<3} {'CH':<5} {'SYMBOL':<12} {'PRICE':>14} {'1H%':>8} {'24H%':>9} {'LIQ':>9} "
           f"{'VOL1H':>9} {'VOL24H':>9} {'B/S1H':>6} {'5M%':>7} {'B/S5M':>6} {'AGE':>6} {'SCORE':>6} {'BOOST':>5}  FAILS / EARLY")
    print(hdr)
    print("-" * len(hdr))
    for i, c in enumerate(cands[:top_n], 1):
        print(f"{i:>2} {'YES' if c['qualifies'] else 'no':<3} {chain_tag(record_chain(c)):<5} {c['symbol'][:12]:<12} {fmt_price(c['price_usd']):>14} "
              f"{fmt_pct(c['price_change_1h_pct']):>8} {fmt_pct(c['price_change_24h_pct']):>9} "
              f"{fmt_big(c['liquidity_usd']):>9} {fmt_big(c['volume_1h_usd']):>9} {fmt_big(c['volume_24h_usd']):>9} "
              f"{c['buy_sell_ratio_1h']:>6.2f} {fmt_pct(c.get('price_change_5m_pct')):>7} "
              f"{(format(c['buy_sell_ratio_5m'], '.2f') if c.get('buy_sell_ratio_5m') is not None else 'n/a'):>6} "
              f"{fmt_age(c.get('pair_age_hours')):>6} {c['score']:>6.2f} "
              f"{('+' + format(c.get('early_bonus', 0.0), '.0f')) if c.get('early_bonus') else '-':>5}  "
              f"{','.join(c['failures']) or '-'}" + (f"  [{','.join(c['early_notes'])}]" if c.get("early_notes") else ""))
        sp = c.get("sizing_plan")
        if sp:
            amt = "skip" if sp["size_usd"] is None else fmt_usd(sp["size_usd"])
            note = f" | {sp['note']}" if sp.get("note") else ""
            print(f"     Sizing: {sp['tier'].upper()} conviction -> {amt}{note} | " + "; ".join(sp["reasons"]))
        sl = signal_line(c)
        if sl:
            print("     " + sl)
        if c.get("security"):
            for line in fmt_security_lines(c["security"]):
                print(line)
        else:
            L = c.get("links") or source_links(c["token_address"], c.get("url"))
            print(f"     {c.get('url') or ''}")
            print("     Links: " + " | ".join(f"{k}: {v}" for k, v in L.items() if k != "dexscreener"))


# --------------------------------------------------------------------------- trading
SNAPSHOT_KEYS = ("liquidity_usd", "volume_1h_usd", "volume_24h_usd", "price_change_1h_pct",
                 "price_change_24h_pct", "buy_sell_ratio_1h", "score", "pair_age_hours", "early_bonus",
                 "price_change_5m_pct", "buy_sell_ratio_5m", "market_cap", "dex", "pool_age_hours",
                 "green_5m_ratio", "max_5m_range_pct", "latest_5m_range_pct", "max_5m_pullback_pct",
                 "candles_5m_count", "steady_climber", "choppy_late_spike", "young_climber_setup", "candle_adj")


def candidate_record(c: dict) -> dict:
    rec = {k: c.get(k) for k in SNAPSHOT_KEYS}
    rec["links"] = c.get("links") or source_links(c["token_address"], c.get("url"))
    rec["security"] = security_summary(c.get("security"))
    rec["feeds"] = sorted(c.get("feeds") or [])
    rec["signal_adj"] = c.get("signal_adj", 0.0)
    rec["smart_money_adj"] = c.get("smart_money_adj", 0.0)
    rec["social_buzz_adj"] = c.get("social_buzz_adj", 0.0)
    rec["signal_notes"] = list(c.get("signal_notes") or [])
    return rec


# --------------------------------------------------------------------------- conviction-based position sizing
DEFAULT_POSITION_SIZING = {
    "enabled": True,
    "min_cash_reserve_usd": 5.0,
    "min_position_size_usd": 8.0,
    "max_position_size_usd": None,  # null = no fixed dollar cap; scales with equity
    "max_position_pct_equity": 0.25,
    "standard": {"pct_equity": 0.10, "min_usd": None, "max_usd": None},
    "high": {"pct_equity": 0.16, "min_usd": None, "max_usd": None,
              "min_score": 36.0, "min_liquidity_usd": 75000.0, "min_volume_1h_usd": 12000.0,
              "min_buy_sell_ratio_1h": 1.5, "max_rugcheck_score_normalised": 10.0, "min_lp_locked_pct": 75.0},
    "top": {"pct_equity": 0.22, "min_usd": None, "max_usd": None,
             "min_score": 42.0, "min_liquidity_usd": 100000.0, "min_volume_1h_usd": 25000.0,
             "min_buy_sell_ratio_1h": 1.8, "max_rugcheck_score_normalised": 10.0, "min_lp_locked_pct": 90.0},
}


def sizing_cfg(cfg: dict) -> dict:
    s = json.loads(json.dumps(DEFAULT_POSITION_SIZING))
    user = cfg.get("position_sizing") or {}
    for k, v in user.items():
        if isinstance(v, dict) and isinstance(s.get(k), dict):
            s[k].update(v)
        else:
            s[k] = v
    return s


def paper_equity(st: dict, cfg: dict) -> float:
    return st["cash_usd"] + sum(position_value(p, cfg) for p in st["open_positions"])


def _eth_tier_security_checks(c: dict, t: dict, name: str, met: list, failed: list) -> None:
    """Ethereum equivalent of the clean-RugCheck requirement for high/top conviction (GoPlus-based).

    Fail closed: the Ethereum security result must exist, come from GoPlus, be available, pass with zero
    rejects AND zero warnings, report is_honeypot == 0 and is_open_source == 1, show none of the GoPlus
    reject flags set, and report LP locked/burned and top-wallet holder figures. LP locked/burned must meet
    the tier's min_lp_locked_pct (same 55% high / 75% top as Solana). For top, the largest non-contract
    untagged wallet must be <= max_insider_network_pct (25%), the Ethereum analogue of the insider cap.
    """
    sec = c.get("security") or {}
    gp = sec.get("goplus") or {}
    if not sec:
        failed.append(f"{name}: no security check")
        return
    if not gp:
        failed.append(f"{name}: goplus unavailable")
        return
    if not gp.get("available"):
        failed.append(f"{name}: goplus unavailable" + (f" ({gp.get('error')})" if gp.get("error") else ""))
        return
    if not sec.get("passed") or not gp.get("passed") or sec.get("rejects") or gp.get("rejects"):
        why = list(sec.get("rejects") or gp.get("rejects") or [])
        failed.append(f"{name}: goplus safety gates not passed" + (": " + "; ".join(str(w) for w in why[:2]) if why else ""))
        return
    warns = list(sec.get("warnings") or []) + [w for w in (gp.get("warnings") or []) if w not in (sec.get("warnings") or [])]
    if warns:
        failed.append(f"{name}: goplus not clean: " + ", ".join(str(w) for w in warns[:3]))
        return
    flags = gp.get("flags") or {}
    if str(flags.get("is_honeypot")) != "0":
        failed.append(f"{name}: goplus honeypot status not confirmed 0")
    if str(flags.get("is_open_source")) != "1":
        failed.append(f"{name}: contract source not verified")
    bad = [k for k in GOPLUS_REJECT_FLAGS if str(flags.get(k)) == "1"]
    if bad:
        failed.append(f"{name}: goplus flags set: " + ", ".join(bad))
    if not any(f.startswith(f"{name}: ") for f in failed):
        met.append("goplus clean (verified source, not honeypot, no flags/warnings)")
    lp = gp.get("lp_locked_or_burned_pct")
    if lp is None:
        failed.append(f"{name}: LP locked/burned n/a (fail closed)")
    elif fnum(lp) < fnum(t["min_lp_locked_pct"]):
        failed.append(f"{name}: LP locked/burned {fnum(lp):.1f}% < {fnum(t['min_lp_locked_pct']):g}%")
    else:
        met.append(f"LP locked/burned {fnum(lp):.1f}% >= {fnum(t['min_lp_locked_pct']):g}%")
    top_eoa = gp.get("top_eoa_holder_pct")
    if top_eoa is None:
        failed.append(f"{name}: top wallet holder n/a (fail closed)")
    elif t.get("max_insider_network_pct") is not None and fnum(top_eoa) > fnum(t["max_insider_network_pct"]):
        failed.append(f"{name}: top wallet holder {fnum(top_eoa):.1f}% > {fnum(t['max_insider_network_pct']):g}%")
    else:
        met.append(f"top wallet holder {fnum(top_eoa):.1f}%")


def _tier_checks(c: dict, t: dict, name: str) -> tuple:
    """Returns (passes, met_reasons, failed_reasons) for a high/top conviction tier."""
    met, failed = [], []
    sc = fnum(c.get("score"))
    (met if sc >= t["min_score"] else failed).append(
        f"score {sc:.2f} {'>=' if sc >= t['min_score'] else '<'} {t['min_score']:g}")
    liq = fnum(c.get("liquidity_usd"))
    (met if liq >= t["min_liquidity_usd"] else failed).append(
        f"liq {fmt_big(liq)} {'>=' if liq >= t['min_liquidity_usd'] else '<'} {fmt_big(t['min_liquidity_usd'])}")
    vol = fnum(c.get("volume_1h_usd"))
    (met if vol >= t["min_volume_1h_usd"] else failed).append(
        f"vol1h {fmt_big(vol)} {'>=' if vol >= t['min_volume_1h_usd'] else '<'} {fmt_big(t['min_volume_1h_usd'])}")
    bs = fnum(c.get("buy_sell_ratio_1h"))
    (met if bs >= t["min_buy_sell_ratio_1h"] else failed).append(
        f"B/S {bs:.2f} {'>=' if bs >= t['min_buy_sell_ratio_1h'] else '<'} {t['min_buy_sell_ratio_1h']:g}")
    sec = c.get("security") or {}
    rug = sec.get("rugcheck") or {}
    if record_chain(c) == "ethereum":
        _eth_tier_security_checks(c, t, name, met, failed)
    elif not sec:
        failed.append("no security check")
    elif not sec.get("passed") or sec.get("rejects"):
        failed.append("safety gates not passed")
    elif not rug.get("available"):
        failed.append("rugcheck unavailable")
    else:
        risks = rug.get("risks") or []
        warns = sec.get("warnings") or []
        if risks or warns:
            names = [r.get("name") for r in risks] or list(warns)
            failed.append("rugcheck not clean: " + ", ".join(str(n) for n in names))
        else:
            met.append("rugcheck clean")
        sn = rug.get("score_normalised")
        if sn is None:
            failed.append("rugcheck score n/a")
        elif fnum(sn) > t["max_rugcheck_score_normalised"]:
            failed.append(f"rugcheck score {sn} > {t['max_rugcheck_score_normalised']:g}")
        else:
            met.append(f"rugcheck score {sn} <= {t['max_rugcheck_score_normalised']:g}")
        lp = rug.get("lp_locked_pct")
        if lp is None:
            failed.append("LP locked n/a")
        elif fnum(lp) < t["min_lp_locked_pct"]:
            failed.append(f"LP locked {fnum(lp):.1f}% < {t['min_lp_locked_pct']:g}%")
        else:
            met.append(f"LP locked {fnum(lp):.1f}% >= {t['min_lp_locked_pct']:g}%")
        if rug.get("mint_authority_active") or rug.get("freeze_authority_active"):
            failed.append("mint/freeze authority active")
        if t.get("max_insider_network_pct") is not None:
            ins = rug.get("insider_network_holding_pct")
            if ins is not None and fnum(ins) > fnum(t["max_insider_network_pct"]):
                failed.append(f"insider network {fnum(ins):.1f}% > {fnum(t['max_insider_network_pct']):g}%")
    if t.get("max_price_change_1h_pct") is not None:
        pc1 = c.get("price_change_1h_pct")
        if pc1 is not None and pc1 > fnum(t["max_price_change_1h_pct"]):
            failed.append(f"1h change {pc1:+.1f}% > {fnum(t['max_price_change_1h_pct']):g}% (extended)")
    if t.get("max_price_change_5m_pct") is not None:
        pc5 = c.get("price_change_5m_pct")
        if pc5 is not None and pc5 > fnum(t["max_price_change_5m_pct"]):
            failed.append(f"5m change {pc5:+.1f}% > {fnum(t['max_price_change_5m_pct']):g}% (spiking)")
    if t.get("min_buy_sell_ratio_5m") is not None and ("buys_5m" in c or "sells_5m" in c):
        b5, s5 = int(fnum(c.get("buys_5m"))), int(fnum(c.get("sells_5m")))
        if b5 + s5 > 0:
            bs5 = b5 / s5 if s5 > 0 else float(b5)
            if bs5 < fnum(t["min_buy_sell_ratio_5m"]):
                failed.append(f"5m B/S {bs5:.2f} < {fnum(t['min_buy_sell_ratio_5m']):g}")
    return (not failed), met, [f"{name}: {f}" for f in failed]


def conviction_tier(c: dict, cfg: dict) -> tuple:
    """Map a candidate to (tier, reasons). Only candidates that qualify can be high/top."""
    s = sizing_cfg(cfg)
    qualifies = c.get("qualifies", True)
    if not qualifies:
        return "standard", ["does not qualify for entry"]
    top_ok, top_met, top_failed = _tier_checks(c, s["top"], "top")
    if top_ok:
        return "top", top_met
    high_ok, high_met, high_failed = _tier_checks(c, s["high"], "high")
    if high_ok:
        return "high", high_met + top_failed[:2]
    return "standard", ["baseline size"] + high_failed[:3]


# --------------------------------------------------------------------------- minimum conviction tier for new entries
MIN_CONVICTION_TIER_RANK = {"standard": 0, "fixed": 0, "high": 1, "top": 2}


def min_conviction_tier(cfg: dict) -> str:
    """position_sizing.min_conviction_tier (or top-level min_conviction_tier). Absent/unknown -> standard (no filter)."""
    raw = (cfg.get("position_sizing") or {}).get("min_conviction_tier", cfg.get("min_conviction_tier"))
    tier = str(raw or "standard").strip().lower()
    return tier if tier in ("standard", "high", "top") else "standard"


def conviction_below_min(tier: str, cfg: dict) -> bool:
    """True when a candidate's conviction tier is below the configured minimum for NEW entries."""
    need = min_conviction_tier(cfg)
    if need == "standard":
        return False
    return MIN_CONVICTION_TIER_RANK.get(str(tier or "standard").lower(), 0) < MIN_CONVICTION_TIER_RANK[need]


def plan_position_size(c: dict, st: dict, cfg: dict, equity: float | None = None) -> dict:
    """Decide the paper dollar size for a new position.

    Returns {tier, reasons, target_usd, size_usd, skip_reason}. size_usd is None when the
    position should not be opened (skip_reason explains why).
    """
    s = sizing_cfg(cfg)
    base = fnum(cfg.get("position_size_usd"), 10.0)
    cash = st["cash_usd"]
    if not s.get("enabled", True):
        ok = cash + 1e-9 >= base
        return {"tier": "fixed", "reasons": ["conviction sizing disabled; position_size_usd"],
                "target_usd": base, "size_usd": base if ok else None,
                "skip_reason": None if ok else "not enough cash"}
    if equity is None:
        equity = paper_equity(st, cfg)
    tier, reasons = conviction_tier(c, cfg)
    t = s[tier]
    # Compounds with equity: target = pct_equity * equity. Tier min_usd/max_usd and the global
    # max_position_size_usd only apply when explicitly set (null = no fixed dollar floor/ceiling).
    target = fnum(t["pct_equity"]) * equity
    if t.get("min_usd") is not None:
        target = max(target, fnum(t["min_usd"]))
    if t.get("max_usd") is not None:
        target = min(target, fnum(t["max_usd"]))
    cap = fnum(s["max_position_pct_equity"], 0.25) * equity
    if s.get("max_position_size_usd") is not None:
        cap = min(cap, fnum(s["max_position_size_usd"]))
    if target > cap:
        reasons = reasons + [f"capped at {fmt_usd(cap)}"]
        target = cap
    target = round(target, 2)
    reserve = fnum(s["min_cash_reserve_usd"])
    investable = max(0.0, cash - reserve)
    min_size = fnum(s["min_position_size_usd"])
    size = target
    if investable + 1e-9 < target:
        size = math.floor(investable * 100) / 100.0
        reasons = reasons + [f"sized down to investable cash {fmt_usd(size)} (cash {fmt_usd(cash)} - reserve {fmt_usd(reserve)})"]
    size = min(size, cash)
    skip = None
    if size + 1e-9 < min_size or size <= 0:
        skip = (f"investable cash {fmt_usd(investable)} below minimum position {fmt_usd(min_size)}")
        size = None
    return {"tier": tier, "reasons": reasons, "target_usd": target,
            "size_usd": None if size is None else round(size, 2), "skip_reason": skip}


def annotate_sizing(cands: list, cfg: dict, st: dict | None) -> None:
    """Attach a display-only sizing plan to qualifying candidates (sequential, like tick would open them)."""
    if st is None:
        st = {"cash_usd": cfg["starting_balance_usd"], "open_positions": []}
    sim = {"cash_usd": st["cash_usd"], "open_positions": list(st["open_positions"])}
    equity = paper_equity(sim, cfg)
    held = {p["token_address"] for p in sim["open_positions"]}
    slots = cfg["max_open_positions"] - len(sim["open_positions"])
    for c in cands:
        if not c.get("qualifies"):
            continue
        plan = dict(plan_position_size(c, sim, cfg, equity))
        if conviction_below_min(plan["tier"], cfg):
            plan["note"] = f"conviction_tier_below_min ({plan['tier']} < min {min_conviction_tier(cfg)})"
        elif c["token_address"] in held:
            plan["note"] = "already held"
        elif slots <= 0:
            plan["note"] = "no free slot"
        elif plan["size_usd"] is None:
            plan["note"] = plan["skip_reason"]
        else:
            plan["note"] = None
            slots -= 1
            sim["cash_usd"] -= plan["size_usd"]
            sim["open_positions"].append({"token_address": c["token_address"], "qty": 0.0, "last_price": 0.0})
        c["sizing_plan"] = plan


# --------------------------------------------------------------------------- one-shot "next good coin gets all unused cash" (paper only)
ALL_CASH_TIER_RANK = {"standard": 0, "fixed": 0, "high": 1, "top": 2}


def all_cash_one_shot_cfg(cfg: dict) -> dict:
    s = sizing_cfg(cfg)
    ac = s.get("next_good_coin_all_cash") or {}
    if not isinstance(ac, dict):
        ac = {}
    return {"enabled": bool(ac.get("enabled", False)),
            "min_tier": str(ac.get("min_tier") or "high").lower(),
            "keep_reserve_usd": max(0.0, fnum(ac.get("keep_reserve_usd"), 0.0))}


def all_cash_one_shot_armed(cfg: dict, st: dict | None) -> bool:
    """Armed only if config says enabled AND the one-shot was never consumed (state flag is authoritative,
    so it can never fire twice even if config.json were re-enabled or a disarm write failed)."""
    if not all_cash_one_shot_cfg(cfg)["enabled"]:
        return False
    if st and st.get("all_cash_one_shot_consumed"):
        return False
    return True


def all_cash_tier_ok(tier: str, cfg: dict) -> bool:
    min_tier = all_cash_one_shot_cfg(cfg)["min_tier"]
    return ALL_CASH_TIER_RANK.get(tier, 0) >= max(1, ALL_CASH_TIER_RANK.get(min_tier, 1))


def plan_all_cash_one_shot(plan: dict, st: dict, cfg: dict) -> dict:
    """Override a high/top plan to deploy all unused cash (minus keep_reserve_usd), bypassing the tier %
    and the max_position_pct_equity cap for this single trade, as long as >= min_position_size_usd."""
    ac = all_cash_one_shot_cfg(cfg)
    s = sizing_cfg(cfg)
    cash = st["cash_usd"]
    size = math.floor(max(0.0, cash - ac["keep_reserve_usd"]) * 100 + 1e-6) / 100.0
    size = min(size, cash)
    min_size = fnum(s["min_position_size_usd"])
    out = dict(plan)
    out["reasons"] = list(plan.get("reasons") or []) + [
        f"one-shot all-cash: {fmt_usd(size)} = unused cash {fmt_usd(cash)} - keep reserve {fmt_usd(ac['keep_reserve_usd'])}"]
    out["target_usd"] = round(size, 2)
    out["all_cash_one_shot"] = True
    if size + 1e-9 < min_size or size <= 0:
        out["size_usd"] = None
        out["skip_reason"] = f"unused cash {fmt_usd(size)} below minimum position {fmt_usd(min_size)} (one-shot stays armed)"
    else:
        out["size_usd"] = round(size, 2)
        out["skip_reason"] = None
    return out


def disarm_all_cash_one_shot(cfg: dict, st: dict, pos: dict) -> None:
    """Record consumption in state (caller persists state) and set enabled=false in config.json atomically."""
    st["all_cash_one_shot_consumed"] = {
        "consumed_at": now_iso(), "position_id": pos.get("id"), "symbol": pos.get("symbol"),
        "chain": record_chain(pos), "cost_usd": pos.get("cost_usd"), "conviction_tier": pos.get("conviction_tier")}
    try:
        with open(CONFIG_PATH) as f:
            disk = json.load(f)
        ps = disk.get("position_sizing")
        if isinstance(ps, dict) and isinstance(ps.get("next_good_coin_all_cash"), dict):
            ps["next_good_coin_all_cash"]["enabled"] = False
            ps["next_good_coin_all_cash"]["consumed_at"] = now_iso()
            atomic_write_json(CONFIG_PATH, disk)
        cfg_ps = cfg.get("position_sizing")
        if isinstance(cfg_ps, dict) and isinstance(cfg_ps.get("next_good_coin_all_cash"), dict):
            cfg_ps["next_good_coin_all_cash"]["enabled"] = False
    except (OSError, ValueError) as e:
        print(f"  [warn] could not disarm next_good_coin_all_cash in config.json ({e}); state flag still prevents re-fire.")


def read_state_readonly() -> dict | None:
    try:
        with open(STATE_PATH) as f:
            st = json.load(f)
        st.setdefault("open_positions", [])
        return st
    except (OSError, ValueError):
        return None


def open_position(st: dict, c: dict, cfg: dict, size: float | None = None,
                  conviction: dict | None = None) -> dict:
    slip = cfg["simulated_fee_slippage_pct"] / 100.0
    size = cfg["position_size_usd"] if size is None else float(size)
    fill = c["price_usd"] * (1.0 + slip)          # pay up for slippage/fees on entry
    pos = {
        "id": st["next_position_id"],
        "chain": record_chain(c),
        "symbol": c["symbol"],
        "token_address": norm_addr(record_chain(c), c["token_address"]),
        "pair_address": norm_addr(record_chain(c), c["pair_address"]),
        "dex": c.get("dex"),
        "url": c["url"] or dex_pair_url(record_chain(c), c["pair_address"]),
        "opened_at": now_iso(),
        "cost_usd": size,
        "conviction_tier": (conviction or {}).get("tier", "fixed"),
        "conviction_reasons": list((conviction or {}).get("reasons") or []),
        "market_price_at_entry": c["price_usd"],
        "entry_fill_price": fill,
        "qty": size / fill,
        "peak_price": c["price_usd"],
        "last_price": c["price_usd"],
        "last_price_at": now_iso(),
        "trailing_active": False,
        "entry_snapshot": {k: c.get(k) for k in SNAPSHOT_KEYS},
        "links": c.get("links") or source_links(c["token_address"], c.get("url")),
        "security": security_summary(c.get("security")),
    }
    if (conviction or {}).get("all_cash_one_shot"):
        pos["all_cash_one_shot"] = True
        pos["sizing_reason"] = "next_good_coin_all_cash one-shot: deployed all unused cash"
    st["next_position_id"] += 1
    st["cash_usd"] -= size
    st["open_positions"].append(pos)
    log_event({"event": "OPEN", "position_id": pos["id"], "chain": pos["chain"], "symbol": pos["symbol"],
               "token_address": pos["token_address"], "pair_address": pos["pair_address"], "url": pos["url"],
               "market_price": c["price_usd"], "fill_price": fill, "qty": pos["qty"], "cost_usd": size,
               "conviction_tier": pos["conviction_tier"], "conviction_reasons": pos["conviction_reasons"],
               "sizing_target_usd": (conviction or {}).get("target_usd"),
               "cash_after": st["cash_usd"], "snapshot": pos["entry_snapshot"],
               "links": pos["links"], "security": pos["security"]})
    return pos


# --------------------------------------------------------------------------- post-close re-entry cooldown
DEFAULT_REENTRY_COOLDOWN = {
    "enabled": True,
    "after_profit_minutes": 60.0,
    "after_stop_loss_minutes": 120.0,
    "after_other_minutes": 90.0,
}


def cooldown_cfg(cfg: dict) -> dict:
    d = dict(DEFAULT_REENTRY_COOLDOWN)
    d.update({k: v for k, v in (cfg.get("reentry_cooldown") or {}).items() if k in DEFAULT_REENTRY_COOLDOWN})
    return d


def _pair_from_url(url) -> str | None:
    if not isinstance(url, str) or "/" not in url:
        return None
    tail = url.rstrip("/").split("/")[-1].split("?")[0]
    return tail.lower() or None


def reentry_cooldown_minutes(trade: dict, cfg: dict) -> float:
    d = cooldown_cfg(cfg)
    if trade.get("reason") == "STOP_LOSS":
        return fnum(d["after_stop_loss_minutes"], 120.0)
    if fnum(trade.get("pnl_usd")) > 0:
        return fnum(d["after_profit_minutes"], 60.0)
    return fnum(d["after_other_minutes"], 90.0)


def active_cooldowns(st: dict | None, cfg: dict, now: datetime | None = None) -> dict:
    """Map address (token mint or pair, lowercased) -> {symbol, reason, closed_at, until, remaining_min}.

    Derived from state['closed_trades'] (closed trades store token_address and the pair in their url) plus an
    optional state['cooldowns'] list, so older state.json files work without migration.
    """
    d = cooldown_cfg(cfg)
    if not st or not d.get("enabled", True):
        return {}
    now = now or datetime.now().astimezone()
    out: dict = {}
    records = list(st.get("closed_trades") or []) + list(st.get("cooldowns") or [])
    for t in records:
        if not isinstance(t, dict):
            continue
        try:
            closed = datetime.fromisoformat(t.get("closed_at"))
        except (TypeError, ValueError):
            continue
        if closed.tzinfo is None:
            closed = closed.astimezone()
        mins = reentry_cooldown_minutes(t, cfg)
        elapsed = (now - closed).total_seconds() / 60.0
        if elapsed >= mins:
            continue
        info = {"symbol": t.get("symbol"), "reason": t.get("reason"), "closed_at": t.get("closed_at"),
                "cooldown_min": mins, "remaining_min": max(mins - elapsed, 0.0)}
        keys = [t.get("token_address"), t.get("pair_address"), _pair_from_url(t.get("url"))]
        tchain = record_chain(t)
        for k in keys:
            if not k:
                continue
            k = _bl_key(tchain, k)
            if k not in out or info["remaining_min"] > out[k]["remaining_min"]:
                out[k] = info
    return out


def cooldown_hit(c: dict, cooldowns: dict) -> dict | None:
    ch = record_chain(c)
    for k in (c.get("token_address"), c.get("pair_address")):
        if k and _bl_key(ch, k) in cooldowns:
            return cooldowns[_bl_key(ch, k)]
    return None


def apply_reentry_cooldowns(cands: list, st: dict | None, cfg: dict, now: datetime | None = None) -> list:
    """Mark candidates whose token/pair was closed recently as not qualifying (failure 'cooldown')."""
    cds = active_cooldowns(st, cfg, now)
    hit = []
    if not cds:
        return hit
    for c in cands:
        info = cooldown_hit(c, cds)
        if info:
            c["cooldown"] = info
            if "cooldown" not in c.get("failures", []):
                c["failures"] = list(c.get("failures") or []) + ["cooldown"]
            c["qualifies"] = False
            hit.append(c)
    if hit:
        cands.sort(key=lambda c: (c["qualifies"], c["score"]), reverse=True)
    return hit


def _print_cooldowns(st: dict | None, cfg: dict) -> None:
    cds = active_cooldowns(st, cfg)
    if not cds:
        return
    seen, parts = set(), []
    for info in cds.values():
        key = (info["symbol"], info["closed_at"])
        if key in seen:
            continue
        seen.add(key)
        parts.append(f"{info['symbol']} ({info['reason']}, {info['remaining_min']:.0f}m left)")
    d = cooldown_cfg(cfg)
    print(f"Re-entry cooldowns active ({d['after_profit_minutes']:g}m after profit / "
          f"{d['after_stop_loss_minutes']:g}m after stop-loss / {d['after_other_minutes']:g}m otherwise): " + ", ".join(parts))


# --------------------------------------------------------------------------- paper profit-lock exits
DEFAULT_PAPER_PROFIT_LOCK = {
    "enabled": True,
    "stop_loss_pct": None,
    "take_profit_pct": None,
    "trailing_stop_activation_pct": None,
    "trailing_stop_pct": None,
    "breakeven_floor_enabled": True,
    "breakeven_floor_min_net_profit_pct": 3.0,
}


# --------------------------------------------------------------------------- loss-coin blacklist
DEFAULT_LOSS_BLACKLIST = {
    "enabled": True,
    "stop_loss_hours": 168.0,
    "other_loss_hours": 24.0,
    "permanent": False,
    "blocked_tokens": [],
    "include_paper_history_in_live": True,
}


def loss_blacklist_cfg(cfg: dict) -> dict:
    d = dict(DEFAULT_LOSS_BLACKLIST)
    user = cfg.get("loss_blacklist") or {}
    d.update({k: v for k, v in user.items() if k in DEFAULT_LOSS_BLACKLIST})
    # accept the alias name loss_blacklist_hours for the stop-loss window
    if "loss_blacklist_hours" in user and "stop_loss_hours" not in user:
        d["stop_loss_hours"] = user["loss_blacklist_hours"]
    if "loss_blacklist_permanent" in user and "permanent" not in user:
        d["permanent"] = user["loss_blacklist_permanent"]
    return d


def is_losing_close(t: dict) -> bool:
    return t.get("reason") == "STOP_LOSS" or fnum(t.get("pnl_usd")) < 0


def _blacklist_records(st: dict | None, include_paper: bool) -> list:
    recs = list((st or {}).get("closed_trades") or [])
    if include_paper:
        paper = read_state_readonly()
        if paper and paper is not st:
            recs += list(paper.get("closed_trades") or [])
    return recs


def active_loss_blacklist(st: dict | None, cfg: dict, now: datetime | None = None,
                          include_paper: bool = False) -> dict:
    """Map address (token mint or pair, lowercased) -> {symbol, reason, closed_at, hours, remaining_h, source}.

    Blocks tokens/pairs whose most recent losing close is still inside its blacklist window. A losing close is
    a STOP_LOSS (blocked stop_loss_hours) or any other close with pnl_usd < 0 (blocked other_loss_hours).
    permanent=true keeps every past loser blocked. Manual cfg blocked_tokens are always blocked.
    """
    d = loss_blacklist_cfg(cfg)
    if not d.get("enabled", True):
        return {}
    now = now or datetime.now().astimezone()
    out: dict = {}
    for t in _blacklist_records(st, include_paper):
        if not isinstance(t, dict) or not is_losing_close(t):
            continue
        hours = fnum(d["stop_loss_hours"], 168.0) if t.get("reason") == "STOP_LOSS" else fnum(d["other_loss_hours"], 24.0)
        remaining = None
        if not d.get("permanent", False):
            try:
                closed = datetime.fromisoformat(t.get("closed_at"))
            except (TypeError, ValueError):
                continue
            if closed.tzinfo is None:
                closed = closed.astimezone()
            elapsed_h = (now - closed).total_seconds() / 3600.0
            if elapsed_h >= hours:
                continue
            remaining = max(hours - elapsed_h, 0.0)
        info = {"symbol": t.get("symbol"), "reason": t.get("reason"), "closed_at": t.get("closed_at"),
                "pnl_usd": t.get("pnl_usd"), "hours": hours, "remaining_h": remaining, "source": "history"}
        tchain = record_chain(t)
        for k in (t.get("token_address"), t.get("pair_address"), _pair_from_url(t.get("url"))):
            if not k:
                continue
            k = _bl_key(tchain, k)
            prev = out.get(k)
            if prev is None or prev.get("source") == "manual" or remaining is None or \
                    (prev.get("remaining_h") is not None and remaining > prev["remaining_h"]):
                if prev is not None and prev.get("source") == "manual":
                    continue
                out[k] = info
    for k in d.get("blocked_tokens") or []:
        # manual entries: plain address ("ethereum:0x.." / "solana:.." prefixes accepted)
        if isinstance(k, dict):
            kch, kaddr = str(k.get("chain") or "solana").lower(), k.get("address")
        elif isinstance(k, str) and ":" in k and k.split(":", 1)[0].lower() in SUPPORTED_CHAINS:
            kch, kaddr = k.split(":", 1)
            kch = kch.lower()
        else:
            kaddr = k
            kch = "ethereum" if str(k or "").lower().startswith("0x") and len(str(k or "")) == 42 else "solana"
        if kaddr:
            out[_bl_key(kch, kaddr)] = {"symbol": None, "reason": "MANUAL", "closed_at": None, "pnl_usd": None,
                                       "hours": None, "remaining_h": None, "source": "manual"}
    return out


def _bl_key(chain: str, addr) -> str:
    """Blacklist key. Solana keeps the legacy lowercased plain key (DexScreener pair URLs are lowercased);
    Ethereum keys are namespaced 'ethereum:<lowercase>' so the two chains never collide."""
    if chain == "ethereum":
        return "ethereum:" + str(addr).lower()
    return str(addr).lower()


def loss_blacklist_hit(c: dict, bl: dict) -> dict | None:
    ch = record_chain(c)
    for k in (c.get("token_address"), c.get("pair_address")):
        if k and _bl_key(ch, k) in bl:
            return bl[_bl_key(ch, k)]
    return None


def apply_loss_blacklist(cands: list, st: dict | None, cfg: dict, now: datetime | None = None,
                         include_paper: bool = False) -> list:
    """Mark candidates whose token/pair previously closed at a loss as not qualifying (failure 'loss-blacklist')."""
    bl = active_loss_blacklist(st, cfg, now, include_paper)
    hit = []
    if not bl:
        return hit
    for c in cands:
        info = loss_blacklist_hit(c, bl)
        if info:
            c["loss_blacklist"] = info
            if "loss-blacklist" not in c.get("failures", []):
                c["failures"] = list(c.get("failures") or []) + ["loss-blacklist"]
            c["qualifies"] = False
            hit.append(c)
    if hit:
        cands.sort(key=lambda c: (c["qualifies"], c["score"]), reverse=True)
    return hit


def _print_loss_blacklist(st: dict | None, cfg: dict, include_paper: bool = False) -> None:
    bl = active_loss_blacklist(st, cfg, None, include_paper)
    if not bl:
        return
    d = loss_blacklist_cfg(cfg)
    seen, parts = set(), []
    for info in bl.values():
        if info["source"] == "manual":
            continue
        key = (info["symbol"], info["closed_at"])
        if key in seen:
            continue
        seen.add(key)
        left = "permanent" if info["remaining_h"] is None else f"{info['remaining_h']:.0f}h left"
        parts.append(f"{info['symbol']} ({info['reason']}, {left})")
    manual = sum(1 for i in bl.values() if i["source"] == "manual")
    print(f"Loss-coin blacklist active (stop-loss closes {fnum(d['stop_loss_hours']):g}h / other losses "
          f"{fnum(d['other_loss_hours']):g}h{', permanent' if d.get('permanent') else ''}): "
          + (", ".join(parts) or "none from history") + (f" | {manual} manual block(s)" if manual else ""))


def paper_exit_params(cfg: dict) -> dict:
    """Paper exit thresholds: paper_profit_lock overrides, else the top-level keys (which live trading uses)."""
    p = dict(DEFAULT_PAPER_PROFIT_LOCK)
    p.update({k: v for k, v in (cfg.get("paper_profit_lock") or {}).items() if k in DEFAULT_PAPER_PROFIT_LOCK})
    out = {}
    for k in ("stop_loss_pct", "take_profit_pct", "trailing_stop_activation_pct", "trailing_stop_pct"):
        out[k] = cfg[k] if (not p.get("enabled", True) or p.get(k) is None) else fnum(p[k], cfg[k])
    out["breakeven_floor_enabled"] = bool(p.get("enabled", True) and p.get("breakeven_floor_enabled", True))
    out["breakeven_floor_min_net_profit_pct"] = fnum(p.get("breakeven_floor_min_net_profit_pct"), 3.0)
    return out


def breakeven_floor_price(pos: dict, cfg: dict, min_net_pct: float) -> float:
    """Market price at which exiting nets exactly min_net_pct over the position cost (entry fill incl. costs)."""
    slip = cfg["simulated_fee_slippage_pct"] / 100.0
    return pos["entry_fill_price"] * (1.0 + min_net_pct / 100.0) / (1.0 - slip)


# --------------------------------------------------------------------------- dead-coin / stale exits
DEFAULT_EXITS = {
    "stale_volume_enabled": True,
    "stale_min_hold_minutes": 45.0,
    "stale_max_volume_1h_usd": 2500.0,
    "stale_min_txns_1h": 20,
    "stagnant_enabled": True,
    "stagnant_min_hold_minutes": 120.0,
    "stagnant_min_gain_pct": 5.0,
}


def exit_cfg(cfg: dict) -> dict:
    e = dict(DEFAULT_EXITS)
    e.update({k: v for k, v in (cfg.get("exits") or {}).items() if k in DEFAULT_EXITS})
    return e


def position_age_minutes(pos: dict, now: datetime | None = None) -> float | None:
    try:
        opened = datetime.fromisoformat(pos["opened_at"])
    except (KeyError, TypeError, ValueError):
        return None
    now = now or datetime.now().astimezone()
    if opened.tzinfo is None:
        opened = opened.astimezone()
    return (now - opened).total_seconds() / 60.0


def stale_exit_reason(pos: dict, pair: dict | None, change_pct: float, cfg: dict,
                      now: datetime | None = None) -> str | None:
    """Dead-coin exits, evaluated after SL/TP/trailing.

    STALE_VOLUME: held >= stale_min_hold_minutes and DexScreener 1h volume < stale_max_volume_1h_usd
                  OR 1h txns (buys + sells) < stale_min_txns_1h.
    STALE_TIME:   held >= stagnant_min_hold_minutes, trailing stop not armed, and price change
                  from entry < stagnant_min_gain_pct.
    Never triggers without live pair data, so a transient API glitch cannot force-close a position.
    """
    if not isinstance(pair, dict) or not pair:
        return None
    age = position_age_minutes(pos, now)
    if age is None:
        return None
    e = exit_cfg(cfg)
    if e["stale_volume_enabled"] and age >= fnum(e["stale_min_hold_minutes"], 45.0):
        vol = pair.get("volume")
        tx = (pair.get("txns") or {}).get("h1") if isinstance(pair.get("txns"), dict) else None
        vol1h = fnum(vol.get("h1"), default=None) if isinstance(vol, dict) and vol.get("h1") is not None else None
        txns1h = None
        if isinstance(tx, dict) and (tx.get("buys") is not None or tx.get("sells") is not None):
            txns1h = int(fnum(tx.get("buys"))) + int(fnum(tx.get("sells")))
        if vol1h is not None and vol1h < fnum(e["stale_max_volume_1h_usd"], 2500.0):
            return "STALE_VOLUME"
        if txns1h is not None and txns1h < int(fnum(e["stale_min_txns_1h"], 20)):
            return "STALE_VOLUME"
    if e["stagnant_enabled"] and age >= fnum(e["stagnant_min_hold_minutes"], 120.0):
        if not pos.get("trailing_active") and change_pct < fnum(e["stagnant_min_gain_pct"], 5.0):
            return "STALE_TIME"
    return None


def close_position(st: dict, pos: dict, price: float, reason: str, cfg: dict) -> dict:
    slip = cfg["simulated_fee_slippage_pct"] / 100.0
    fill = price * (1.0 - slip)                   # receive less on exit
    proceeds = pos["qty"] * fill
    pnl = proceeds - pos["cost_usd"]
    trade = {
        "id": pos["id"], "chain": record_chain(pos), "symbol": pos["symbol"], "token_address": pos["token_address"],
        "pair_address": pos.get("pair_address"), "url": pos["url"],
        "opened_at": pos["opened_at"], "closed_at": now_iso(), "reason": reason,
        "cost_usd": pos["cost_usd"], "entry_fill_price": pos["entry_fill_price"],
        "exit_market_price": price, "exit_fill_price": fill, "qty": pos["qty"],
        "proceeds_usd": proceeds, "pnl_usd": pnl, "pnl_pct": pnl / pos["cost_usd"] * 100.0,
        "peak_price": pos["peak_price"],
        "conviction_tier": pos.get("conviction_tier"),
        "links": pos.get("links") or source_links(pos["token_address"], pos.get("url")),
        "dex": pos.get("dex"),
        "entry_snapshot": pos.get("entry_snapshot"),
    }
    st["cash_usd"] += proceeds
    st["open_positions"] = [p for p in st["open_positions"] if p["id"] != pos["id"]]
    if pos.get("copy_source"):
        trade["copy_source"] = pos.get("copy_source")
    st["closed_trades"].append(trade)
    log_event({"event": "CLOSE", "position_id": pos["id"],
               **{k: v for k, v in trade.items() if k != "id"}, "cash_after": st["cash_usd"]})
    return trade


# --------------------------------------------------------------------------- partial take-profit + runner trail (paper)
# Sell partial_take_profit_fraction at take_profit_pct, keep the rest open as a runner.
# Before the partial, STOP_LOSS / TRAILING_STOP / BREAKEVEN_FLOOR / stale exits are unchanged.
DEFAULT_PARTIAL_RUNNER = {
    "partial_take_profit_enabled": True,
    "partial_take_profit_fraction": 0.50,
    "runner_trailing_stop_pct": 12.0,
    "runner_floor_pct": 0.0,
}

# Prolonged missing DexScreener quotes (delisted / drained pools that stop printing).
DEFAULT_MISSING_QUOTE = {
    "missing_quote_close_cycles": 36,
    "missing_quote_close_minutes": 15.0,
}


def partial_runner_cfg(cfg: dict) -> dict:
    out = dict(DEFAULT_PARTIAL_RUNNER)
    for k in DEFAULT_PARTIAL_RUNNER:
        if k in cfg and cfg[k] is not None:
            out[k] = cfg[k]
    out["partial_take_profit_enabled"] = bool(out["partial_take_profit_enabled"])
    frac = fnum(out["partial_take_profit_fraction"], 0.50)
    if not (0.0 < frac < 1.0):
        frac = 0.50
    out["partial_take_profit_fraction"] = frac
    out["runner_trailing_stop_pct"] = fnum(out["runner_trailing_stop_pct"], 12.0)
    out["runner_floor_pct"] = fnum(out["runner_floor_pct"], 0.0)
    return out


def missing_quote_cfg(cfg: dict) -> dict:
    out = dict(DEFAULT_MISSING_QUOTE)
    for k in DEFAULT_MISSING_QUOTE:
        if k in cfg and cfg[k] is not None:
            out[k] = cfg[k]
    out["missing_quote_close_cycles"] = int(fnum(out["missing_quote_close_cycles"], 36))
    out["missing_quote_close_minutes"] = fnum(out["missing_quote_close_minutes"], 15.0)
    return out


def partial_take_profit(st: dict, pos: dict, price: float, cfg: dict) -> dict:
    """Sell a fraction of an open position at price. Leaves the runner open. Same exit fee/slippage as close_position."""
    pr = partial_runner_cfg(cfg)
    frac = pr["partial_take_profit_fraction"]
    slip = cfg["simulated_fee_slippage_pct"] / 100.0
    fill = price * (1.0 - slip)
    sell_qty = pos["qty"] * frac
    cost_sold = pos["cost_usd"] * frac
    proceeds = sell_qty * fill
    pnl = proceeds - cost_sold
    trade = {
        "id": pos["id"], "chain": record_chain(pos), "symbol": pos["symbol"], "token_address": pos["token_address"],
        "pair_address": pos.get("pair_address"), "url": pos["url"],
        "opened_at": pos["opened_at"], "closed_at": now_iso(), "reason": "PARTIAL_TAKE_PROFIT",
        "cost_usd": cost_sold, "entry_fill_price": pos["entry_fill_price"],
        "exit_market_price": price, "exit_fill_price": fill, "qty": sell_qty,
        "proceeds_usd": proceeds, "pnl_usd": pnl, "pnl_pct": (pnl / cost_sold * 100.0) if cost_sold else 0.0,
        "peak_price": pos["peak_price"],
        "conviction_tier": pos.get("conviction_tier"),
        "links": pos.get("links") or source_links(pos["token_address"], pos.get("url")),
        "partial": True,
        "partial_fraction": frac,
    }
    st["cash_usd"] += proceeds
    pos["qty"] = pos["qty"] - sell_qty
    pos["cost_usd"] = pos["cost_usd"] - cost_sold
    pos["partial_tp_taken"] = True
    pos["trailing_active"] = True
    pos["peak_price"] = max(pos.get("peak_price") or price, price)
    pos["partial_tp_at"] = trade["closed_at"]
    pos["partial_tp_price"] = price
    if pos.get("copy_source"):
        trade["copy_source"] = pos.get("copy_source")
    st["closed_trades"].append(trade)
    log_event({"event": "PARTIAL_TAKE_PROFIT", "position_id": pos["id"],
               **{k: v for k, v in trade.items() if k != "id"}, "cash_after": st["cash_usd"],
               "remaining_qty": pos["qty"], "remaining_cost_usd": pos["cost_usd"]})
    return trade


def _elapsed_minutes_since(ts, now: datetime | None = None) -> float | None:
    if not ts:
        return None
    try:
        then = datetime.fromisoformat(ts)
    except (TypeError, ValueError):
        return None
    now = now or datetime.now().astimezone()
    if then.tzinfo is None:
        then = then.astimezone()
    if now.tzinfo is None:
        now = now.astimezone()
    return (now - then).total_seconds() / 60.0


def note_missing_quote(pos: dict, cfg: dict, now: datetime | None = None) -> bool:
    """Count a consecutive missing live quote. Return True when the dead-pool rule says to close.

    Close only when the quote has been missing for at least missing_quote_close_minutes since
    last_price_at AND we have seen repeated misses:
      missing_quote_count >= missing_quote_close_cycles
      OR missing_quote_count >= 3
    A short DexScreener hiccup (a couple of cycles, or under 15 minutes) never closes.
    """
    pos["missing_quote_count"] = int(pos.get("missing_quote_count") or 0) + 1
    mq = missing_quote_cfg(cfg)
    elapsed = _elapsed_minutes_since(pos.get("last_price_at") or pos.get("opened_at"), now)
    if elapsed is None:
        return False
    count = int(pos["missing_quote_count"])
    cycles = max(int(mq["missing_quote_close_cycles"]), 1)
    minutes = fnum(mq["missing_quote_close_minutes"], 15.0)
    repeated = count >= cycles or count >= 3
    return elapsed >= minutes and repeated


def close_dead_no_quote(st: dict, pos: dict, cfg: dict) -> dict:
    """Close a position whose pool stopped quoting, at $0 proceeds."""
    trade = close_position(st, pos, 0.0, "POOL_DEAD_NO_QUOTE", cfg)
    # close_position already uses price 0 -> fill 0, proceeds 0, pnl = -cost, pnl_pct = -100.
    return trade


# --------------------------------------------------------------------------- bad price-print guard (paper)
# 2026-12-22: DexScreener printed ~$0.4455 / ~$0.4341 with liquidity.usd 0 / 0.04 for two drained pools
# (#20, #21), ~9,000-11,000x above entry, which booked fake TAKE_PROFITs. Quotes are sanity-checked here
# before they can update last/peak price or trigger any exit.
PRICE_GUARD_MIN_LIQUIDITY_USD = 1000.0   # below this (or missing) the pool is treated as drained/unreliable
PRICE_GUARD_MAX_UP_JUMP = 5.0            # upward move vs last accepted price above this needs confirmation
PRICE_GUARD_CONFIRM_TOLERANCE = 0.5      # confirming quote must be within +/-50% of the pending spike
PRICE_GUARD_DRAINED_CONFIRMATIONS = 12   # consecutive drained quotes (~1 min at 5s) before closing as rugged


def pair_liquidity_usd(pair: dict | None):
    """liquidity.usd from a DexScreener pair, or None when the field is missing/unparseable."""
    liq = (pair or {}).get("liquidity")
    if not isinstance(liq, dict) or liq.get("usd") is None:
        return None
    try:
        v = float(liq.get("usd"))
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def guard_price_quote(pos: dict, pair: dict | None, price: float):
    """Sanity-check a quote for an open paper position.

    Returns (action, note): action is "accept" (use the quote normally), "skip" (ignore this quote,
    keep last accepted price, evaluate nothing) or "drained" (pool drained for
    PRICE_GUARD_DRAINED_CONFIRMATIONS consecutive quotes: close at the last accepted price).
    Mutates only the guard bookkeeping keys on pos (drained_quote_count, pending_spike_price).
    """
    tag = f"{pos.get('symbol')}"
    liq = pair_liquidity_usd(pair)
    if liq is None or liq < PRICE_GUARD_MIN_LIQUIDITY_USD:
        n = int(pos.get("drained_quote_count") or 0) + 1
        pos["drained_quote_count"] = n
        pos.pop("pending_spike_price", None)
        liq_txt = "missing" if liq is None else f"${liq:,.2f}"
        if liq is not None and n >= PRICE_GUARD_DRAINED_CONFIRMATIONS:
            return "drained", (f"{tag}: pool liquidity {liq_txt} < ${PRICE_GUARD_MIN_LIQUIDITY_USD:,.0f} for {n} consecutive "
                                 f"quotes (bad print {fmt_price(price)} ignored); closing at last accepted price")
        return "skip", (f"{tag}: ignoring quote {fmt_price(price)} with liquidity {liq_txt} "
                         f"(< ${PRICE_GUARD_MIN_LIQUIDITY_USD:,.0f}); keeping last price {fmt_price(pos['last_price'])} "
                         f"[{n}/{PRICE_GUARD_DRAINED_CONFIRMATIONS}]")
    pos["drained_quote_count"] = 0
    ref = fnum(pos.get("last_price")) or fnum(pos.get("market_price_at_entry"))
    if ref > 0 and price > ref * PRICE_GUARD_MAX_UP_JUMP:
        pending = fnum(pos.get("pending_spike_price"))
        if pending > 0 and abs(price / pending - 1.0) <= PRICE_GUARD_CONFIRM_TOLERANCE:
            pos.pop("pending_spike_price", None)
            return "accept", f"{tag}: upward jump {price / ref:.1f}x confirmed by second quote, accepting {fmt_price(price)}"
        pos["pending_spike_price"] = price
        return "skip", (f"{tag}: ignoring unconfirmed upward jump {fmt_price(ref)} -> {fmt_price(price)} "
                         f"({price / ref:.1f}x) with liquidity ${liq:,.0f}; waiting for confirmation")
    pos.pop("pending_spike_price", None)
    return "accept", ""


def refresh_positions(st: dict, cfg: dict):
    """Update open positions with live prices and apply exit rules. Returns (closed trades, warnings)."""
    closed, warnings = [], []
    positions = st["open_positions"]
    if not positions:
        return closed, warnings
    by_chain: dict = {}
    for p in positions:
        by_chain.setdefault(record_chain(p), []).append(p)
    pair_lookup: dict = {}
    for chain, plist in by_chain.items():
        addrs = list(dict.fromkeys(norm_addr(chain, p["token_address"]) for p in plist))
        fetch_failed = False
        try:
            fetched = fetch_pairs_for_tokens(addrs) if chain == CHAIN else fetch_pairs_for_tokens(addrs, chain=chain)
        except Exception as e:
            warnings.append(f"{chain}: price fetch failed ({e})")
            fetched = []
            fetch_failed = True
        # fetch_pairs_for_tokens swallows API errors and returns []. An empty response for a
        # chain that has open positions is treated as an outage, not as every pool being delisted,
        # so a DexScreener failure cannot zero the book. A token missing from a non-empty response
        # is a real missing quote.
        if not fetch_failed and not fetched:
            fetch_failed = True
        pair_lookup_failed = fetch_failed
        by_pair_addr = {}
        for fp in fetched:
            if fp.get("chainId") == chain and fp.get("pairAddress"):
                by_pair_addr[str(fp.get("pairAddress")).lower()] = fp
        if chain == CHAIN:
            best = best_pairs_by_token(fetched, wanted=set(addrs))
        else:
            best = best_pairs_by_token(fetched, wanted=set(addrs), chain=chain)
        pair_lookup[chain] = (by_pair_addr, best, pair_lookup_failed)

    for pos in list(positions):
        chain = record_chain(pos)
        by_pair_addr, best, fetch_failed = pair_lookup.get(chain, ({}, {}, True))
        pair = by_pair_addr.get(str(pos.get("pair_address") or "").lower())
        if pair is None:
            pair = best.get(norm_addr(chain, pos["token_address"]))
            if pair is None and chain == CHAIN:
                pair = best.get(pos["token_address"])
        if pair is not None and pair.get("chainId") != chain:
            pair = None
        price = fnum(pair.get("priceUsd"), default=0.0) if pair else 0.0
        if price <= 0:
            warnings.append(f"{chain_tag(chain)} {pos['symbol']}: live price unavailable, keeping last price {fmt_price(pos['last_price'])}")
            if not fetch_failed:
                if note_missing_quote(pos, cfg):
                    closed.append(close_dead_no_quote(st, pos, cfg))
                    warnings.append(f"{chain_tag(chain)} {pos['symbol']}: no live quote for "
                                    f"{int(pos.get('missing_quote_count') or 0)} checks and "
                                    f">= {missing_quote_cfg(cfg)['missing_quote_close_minutes']:g} min since last price; "
                                    f"closing as POOL_DEAD_NO_QUOTE at $0")
                else:
                    warnings.append(f"{chain_tag(chain)} {pos['symbol']}: missing quote "
                                    f"{int(pos.get('missing_quote_count') or 0)} consecutive; not closing yet")
            continue
        # A live price came back (even if the drained-pool guard later rejects it): quote is not missing.
        pos["missing_quote_count"] = 0
        action, note = guard_price_quote(pos, pair, price)
        if action != "accept":
            warnings.append(f"{chain_tag(chain)} {note}")
            if action == "drained":
                exit_px = fnum(pos.get("last_price")) or fnum(pos.get("market_price_at_entry"))
                if exit_px > 0:
                    closed.append(close_position(st, pos, exit_px, "POOL_DRAINED", cfg))
            continue
        if note:
            warnings.append(f"{chain_tag(chain)} {note}")
        reason = evaluate_exit(pos, pair, price, cfg)
        if reason == "PARTIAL_TAKE_PROFIT":
            closed.append(partial_take_profit(st, pos, price, cfg))
        elif reason:
            closed.append(close_position(st, pos, price, reason, cfg))
    return closed, warnings


def evaluate_exit(pos: dict, pair: dict | None, price: float, cfg: dict, now: datetime | None = None) -> str | None:
    """Shared exit decision (paper tick, 60s watcher, status, and live_executor): updates last/peak price and
    trailing flag on pos, returns the exit reason or None.

    Order: STOP_LOSS -> TAKE_PROFIT -> TRAILING_STOP -> BREAKEVEN_FLOOR -> STALE_VOLUME / STALE_TIME.
    Thresholds come from paper_exit_params (paper_profit_lock overrides: -12% SL, +35% TP, trail arms at
    +10% and trails 7%, +3% net breakeven floor once armed).
    """
    pos["last_price"] = price
    pos["last_price_at"] = now_iso()
    pos["peak_price"] = max(pos.get("peak_price") or price, price)
    entry_mkt = pos.get("market_price_at_entry") or pos.get("entry_price_usd")
    change = (price / entry_mkt - 1.0) * 100.0
    peak_change = (pos["peak_price"] / entry_mkt - 1.0) * 100.0
    xp = paper_exit_params(cfg)
    if peak_change >= xp["trailing_stop_activation_pct"]:
        pos["trailing_active"] = True

    reason = None
    pr = partial_runner_cfg(cfg)
    if pos.get("partial_tp_taken"):
        # Runner half: do not cap at take_profit_pct again. Wider trail off the peak, plus a
        # floor at the entry fill price so the second half is not given back through entry.
        trail = pr["runner_trailing_stop_pct"]
        peak = fnum(pos.get("peak_price")) or price
        if price <= peak * (1.0 - trail / 100.0):
            reason = "RUNNER_TRAILING_STOP"
        entry_fill = fnum(pos.get("entry_fill_price"))
        if not reason and entry_fill > 0 and price <= entry_fill * (1.0 + pr["runner_floor_pct"] / 100.0):
            reason = "RUNNER_TRAILING_STOP"
        if not reason:
            stale = stale_exit_reason(pos, pair, change, cfg, now)
            # STALE_TIME is skipped for an armed runner; STALE_VOLUME still applies.
            if stale == "STALE_VOLUME":
                reason = stale
        return reason
    if change <= xp["stop_loss_pct"]:
        reason = "STOP_LOSS"
    elif change >= xp["take_profit_pct"]:
        if pr["partial_take_profit_enabled"] and not pos.get("partial_tp_taken"):
            reason = "PARTIAL_TAKE_PROFIT"
        else:
            reason = "TAKE_PROFIT"
    elif pos["trailing_active"] and price <= pos["peak_price"] * (1.0 - xp["trailing_stop_pct"] / 100.0):
        reason = "TRAILING_STOP"
    # Profit floor for the pre-partial half: once the peak (same basis as trailing activation,
    # peak_price vs market_price_at_entry) reaches profit_floor_activation_pct, exit if the mark
    # falls to entry_fill_price * (1 + profit_floor_pct/100). A 4% trail from a +10% peak is
    # already above this floor, so TRAILING_STOP normally fires first on a gradual pullback.
    # The floor still labels a pullback that is at/below +3% when the trail did not already
    # close the position, and it does not apply to runners.
    if not reason:
        floor_act = cfg.get("profit_floor_activation_pct")
        floor_pct = cfg.get("profit_floor_pct")
        entry_fill = fnum(pos.get("entry_fill_price"))
        if floor_act is not None and floor_pct is not None and entry_fill > 0:
            if peak_change >= fnum(floor_act, 10.0) and price <= entry_fill * (1.0 + fnum(floor_pct, 3.0) / 100.0):
                reason = "PROFIT_FLOOR"
    # Only once the recorded peak proves the trail was earned (legacy/fixture positions flagged
    # trailing_active without a qualifying peak are left to the older rules).
    if (not reason and pos.get("trailing_active") and xp["breakeven_floor_enabled"]
            and pos.get("entry_fill_price") and peak_change >= xp["trailing_stop_activation_pct"]):
        floor = breakeven_floor_price(pos, cfg, xp["breakeven_floor_min_net_profit_pct"])
        if price <= floor:
            reason = "BREAKEVEN_FLOOR"
    if not reason:
        reason = stale_exit_reason(pos, pair, change, cfg, now)
    return reason


def position_value(pos: dict, cfg: dict) -> float:
    """Liquidation value net of simulated exit fee/slippage."""
    slip = cfg["simulated_fee_slippage_pct"] / 100.0
    return pos["qty"] * pos["last_price"] * (1.0 - slip)


# --------------------------------------------------------------------------- commands
def cmd_scan(cfg, args):
    print(f"Scanning live {' + '.join(enabled_chains(cfg))} market data from DexScreener/GeckoTerminal at {now_iso()} ...")
    cands = scan_market(cfg)
    run_security_checks(cands, cfg)
    st_ro = read_state_readonly()
    apply_reentry_cooldowns(cands, st_ro, cfg)
    apply_loss_blacklist(cands, st_ro, cfg)
    annotate_sizing(cands, cfg, st_ro)
    print()
    print_candidates(cands, args.top or cfg.get("scan_top_n", 15))
    _print_cooldowns(st_ro, cfg)
    _print_loss_blacklist(st_ro, cfg)
    _print_entry_rules(cfg)
    _print_sizing_legend(cfg)
    print_signal_status(cfg)
    q = [c for c in cands if c["qualifies"]]
    blocked = [c for c in cands if "security" in c["failures"]]
    print(f"\n{len(q)} candidate(s) qualify for entry right now"
          + (f" ({len(blocked)} passed market filters but failed safety gates: " + ", ".join(c['symbol'] for c in blocked) + ")" if blocked else "") + ".")
    return 0


def cmd_tick(cfg, args):
    # Phase 1: manage exits under the state lock and persist before the (slow) market scan, so the
    # 60s exit watcher is never blocked by discovery/security checks.
    with state_lock():
        st = load_state(cfg)
        st["tick_count"] += 1
        print(f"=== TICK #{st['tick_count']} at {now_iso()} (paper trading) ===")

        n_before = len(st["open_positions"])
        closed, warnings = refresh_positions(st, cfg)
        save_state(st)
    for w in warnings:
        print("  [warn]", w)
    for t in closed:
        print(f"  CLOSED {chain_tag(record_chain(t))} {t['symbol']} via {t['reason']} @ {fmt_price(t['exit_market_price'])} "
              f"PnL {fmt_usd(t['pnl_usd'])} ({fmt_pct(t['pnl_pct'])})")
    if n_before and not closed:
        print(f"  Checked {n_before} open position(s); no exits triggered.")
    elif not n_before:
        print("  No open positions to manage.")

    # Copy-trade signals run after exits and before the regular market scan, so they get
    # first claim on free slots. Failures stay inside copy_trader and never abort the tick.
    try:
        import copy_trader
        copy_trader.run_copy_trading(sys.modules[__name__], cfg)
        with state_lock():
            st = load_state(cfg)
    except Exception as e:
        print(f"  [copy_trade] skipped: {type(e).__name__}: {e}")

    try:
        _funnel_st_before = copy.deepcopy(st)
    except Exception:
        _funnel_st_before = st
    cands = scan_market(cfg)
    run_security_checks(cands, cfg)
    cooled = apply_reentry_cooldowns(cands, st, cfg)
    blacklisted = apply_loss_blacklist(cands, st, cfg)
    held = {pos_key(p) for p in st["open_positions"]}
    held_pairs = {(record_chain(p), str(p.get("pair_address") or "").lower()) for p in st["open_positions"]}
    opened = []
    plan_targets = {}
    global _LOG_SUSPENDED
    _LOG_SUSPENDED = True
    sizing_on = bool(sizing_cfg(cfg).get("enabled", True))
    armed = all_cash_one_shot_armed(cfg, st)
    entry_cands = cands
    if armed:
        ac = all_cash_one_shot_cfg(cfg)
        print(f"  One-shot all-cash ARMED: unused cash is held for the next clean {ac['min_tier']}/top-conviction coin "
              f"(keep reserve {fmt_usd(ac['keep_reserve_usd'])}); standard-tier entries are paused until it fires.")
        # Evaluate high/top candidates first so a good coin gets the full cash before anything else.
        entry_cands = sorted(cands, key=lambda x: 0 if all_cash_tier_ok(conviction_tier(x, cfg)[0], cfg) else 1)
    planned_all_cash = set()
    for c in entry_cands:
        if not c["qualifies"] or pos_key(c) in held:
            continue
        if cooldown_hit(c, active_cooldowns(st, cfg)) or (record_chain(c), str(c.get("pair_address") or "").lower()) in held_pairs:
            continue
        if loss_blacklist_hit(c, active_loss_blacklist(st, cfg)):
            continue
        if record_chain(c) == "ethereum" and not (c.get("security") or {}).get("passed"):
            print(f"  SKIPPED [ETH] {c['symbol']} (not GoPlus-verified; fail closed)")
            continue
        tier_gate = conviction_tier(c, cfg)[0] if sizing_on else "fixed"
        if conviction_below_min(tier_gate, cfg):
            print(f"  SKIPPED {chain_tag(record_chain(c))} {c['symbol']} ({tier_gate} conviction): "
                  f"conviction_tier_below_min (minimum for new entries is {min_conviction_tier(cfg)}).")
            continue
        if len(st["open_positions"]) >= cfg["max_open_positions"]:
            break
        if not sizing_on and st["cash_usd"] + 1e-9 < cfg["position_size_usd"]:
            print("  Not enough cash to open another position.")
            break
        armed = armed and all_cash_one_shot_armed(cfg, st)
        if armed:
            tier_now = conviction_tier(c, cfg)[0]
            if not all_cash_tier_ok(tier_now, cfg):
                print(f"  HELD {chain_tag(record_chain(c))} {c['symbol']} ({tier_now} conviction): one-shot all-cash is armed; "
                      f"unused cash {fmt_usd(st['cash_usd'])} is reserved for the next high/top coin.")
                continue
            plan = plan_all_cash_one_shot(plan_position_size(c, st, cfg), st, cfg)
            if plan["size_usd"] is None:
                print(f"  SKIPPED {c['symbol']} ({plan['tier']} conviction): {plan['skip_reason']}.")
                continue
        else:
            plan = plan_position_size(c, st, cfg)
        if plan["size_usd"] is None:
            if sizing_on:
                print(f"  SKIPPED {c['symbol']} ({plan['tier']} conviction, target {fmt_usd(plan['target_usd'])}): "
                      f"{plan['skip_reason']}.")
            else:
                print("  Not enough cash to open another position.")
            break
        pos = open_position(st, c, cfg, size=plan["size_usd"], conviction=plan)
        if plan.get("all_cash_one_shot"):
            planned_all_cash.add(id(pos))
            armed = False
        plan_targets[id(pos)] = plan.get("target_usd")
        held.add(pos_key(c))
        held_pairs.add((record_chain(c), str(c.get("pair_address") or "").lower()))
        opened.append((pos, c))

    blocked = [c for c in cands if "security" in c["failures"]]
    for c in blocked:
        print(f"  SKIPPED {chain_tag(record_chain(c))} {c['symbol']} (failed safety gates): " + "; ".join(c["security"]["rejects"]))
    for c in blacklisted:
        lb = c.get("loss_blacklist") or {}
        left = "manual" if lb.get("source") == "manual" else (
            "permanent" if lb.get("remaining_h") is None else f"{fnum(lb.get('remaining_h')):.0f}h left")
        print(f"  SKIPPED {chain_tag(record_chain(c))} {c['symbol']} (loss-coin blacklist: previously closed via {lb.get('reason')}, {left})")
    for c in cooled:
        cd = c.get("cooldown") or {}
        if pos_key(c) not in {pos_key(p) for p in st["open_positions"]}:
            print(f"  SKIPPED {chain_tag(record_chain(c))} {c['symbol']} (re-entry cooldown: closed via {cd.get('reason')} at "
                  f"{str(cd.get('closed_at'))[11:16]}, {fnum(cd.get('remaining_min')):.0f}m left)")
    planned = opened

    # Phase 2: re-acquire the lock and merge planned entries into the CURRENT state, so any exit the
    # watcher applied during the scan is preserved (never resurrect a closed position / lose its cash).
    try:
        with state_lock():
            fresh = load_state(cfg)
            fresh["tick_count"] = max(int(fresh.get("tick_count", 0)), int(st.get("tick_count", 0)))
            held = {pos_key(p) for p in fresh["open_positions"]}
            held_pairs = {(record_chain(p), str(p.get("pair_address") or "").lower()) for p in fresh["open_positions"]}
            cds = active_cooldowns(fresh, cfg)
            bl_fresh = active_loss_blacklist(fresh, cfg)
            opened = []
            merge_drops = {}
            for pos, c in planned:
                why = None
                is_all_cash = id(pos) in planned_all_cash
                if pos_key(c) in held or (record_chain(c), str(c.get("pair_address") or "").lower()) in held_pairs:
                    why = "already held"
                elif cooldown_hit(c, cds):
                    why = "re-entry cooldown"
                elif loss_blacklist_hit(c, bl_fresh):
                    why = "loss-coin blacklist"
                elif len(fresh["open_positions"]) >= cfg["max_open_positions"]:
                    why = "no free slot"
                elif conviction_below_min(pos.get("conviction_tier") or "standard", cfg):
                    why = "conviction_tier_below_min"
                elif is_all_cash and fresh.get("all_cash_one_shot_consumed"):
                    why = "one-shot all-cash already consumed"
                elif is_all_cash:
                    # Re-size to ALL unused cash in the CURRENT state (watcher may have freed/used cash).
                    re_plan = plan_all_cash_one_shot({"tier": pos.get("conviction_tier"), "reasons": []}, fresh, cfg)
                    if re_plan["size_usd"] is None:
                        why = "unused cash below minimum position"
                    elif abs(re_plan["size_usd"] - pos["cost_usd"]) > 1e-9:
                        pos = copy.deepcopy(pos)
                        pos["qty"] = pos["qty"] * re_plan["size_usd"] / pos["cost_usd"]
                        pos["cost_usd"] = re_plan["size_usd"]
                elif fresh["cash_usd"] + 1e-9 < pos["cost_usd"]:
                    why = "not enough cash"
                if why:
                    try:
                        merge_drops[id(c)] = why
                    except Exception:
                        pass
                    print(f"  NOTE {c['symbol']} entry dropped at merge ({why}; state changed during scan).")
                    continue
                newp = copy.deepcopy(pos)
                newp["id"] = fresh["next_position_id"]
                fresh["next_position_id"] += 1
                fresh["cash_usd"] -= newp["cost_usd"]
                fresh["open_positions"].append(newp)
                held.add(pos_key(c))
                held_pairs.add((record_chain(c), str(c.get("pair_address") or "").lower()))
                opened.append((newp, c))
                if is_all_cash and not fresh.get("all_cash_one_shot_consumed"):
                    newp["all_cash_one_shot"] = True
                    newp["sizing_reason"] = "next_good_coin_all_cash one-shot: deployed all unused cash"
                    disarm_all_cash_one_shot(cfg, fresh, newp)
                    print(f"  ONE-SHOT ALL-CASH deployed {fmt_usd(newp['cost_usd'])} into {newp['symbol']} "
                          f"[{newp.get('conviction_tier')} conviction]; next_good_coin_all_cash disarmed.")
                _LOG_SUSPENDED = False
                log_event({"event": "OPEN", "position_id": newp["id"], "chain": record_chain(newp), "symbol": newp["symbol"],
                           "token_address": newp["token_address"], "pair_address": newp["pair_address"],
                           "url": newp["url"],
                           "market_price": c["price_usd"], "fill_price": newp["entry_fill_price"], "qty": newp["qty"],
                           "cost_usd": newp["cost_usd"],
                           "conviction_tier": newp["conviction_tier"], "conviction_reasons": newp["conviction_reasons"],
                           "sizing_target_usd": plan_targets.get(id(pos)),
                           "all_cash_one_shot": bool(newp.get("all_cash_one_shot")),
                           "cash_after": fresh["cash_usd"], "snapshot": newp["entry_snapshot"],
                           "links": newp["links"], "security": newp["security"]})
                _LOG_SUSPENDED = True
            st = fresh
            save_state(st)
    finally:
        _LOG_SUSPENDED = False
    for pos, c in opened:
        print(f"  OPENED #{pos['id']} {chain_tag(record_chain(pos))} {c['symbol']} {fmt_usd(pos['cost_usd'])} [{pos.get('conviction_tier', 'fixed')} conviction] @ market {fmt_price(c['price_usd'])} "
              f"(fill {fmt_price(pos['entry_fill_price'])}) | 1h {fmt_pct(c['price_change_1h_pct'])} "
              f"24h {fmt_pct(c['price_change_24h_pct'])} | liq {fmt_big(c['liquidity_usd'])} "
              f"| vol1h {fmt_big(c['volume_1h_usd'])} | vol24h {fmt_big(c['volume_24h_usd'])} "
              f"| B/S {c['buy_sell_ratio_1h']:.2f} | age {fmt_age(c.get('pair_age_hours'))} | score {c['score']}"
              + (f" (early/trending +{c['early_bonus']:.0f}: {','.join(c['early_notes'])})" if c.get("early_bonus") else ""))
        if pos.get("conviction_reasons"):
            print("     Conviction: " + "; ".join(pos["conviction_reasons"]))
        if signal_line(c):
            print("     " + signal_line(c))
        for line in fmt_security_lines(c.get("security")) or [f"     {c['url']}"]:
            print(line)
    if not opened:
        print("  No new positions opened.")
    equity = st["cash_usd"] + sum(position_value(p, cfg) for p in st["open_positions"])
    _tick_event = {"event": "TICK", "tick": st["tick_count"], "opened": [p["symbol"] for p, _ in opened],
               "closed": [t["symbol"] for t in closed], "cash_usd": round(st["cash_usd"], 6),
               "open_positions": len(st["open_positions"]), "equity_usd": round(equity, 6),
               "security_skipped": {c["symbol"]: c["security"]["rejects"] for c in blocked},
               "shortlist": [{"symbol": c["symbol"], **candidate_record(c)} for c in cands if c.get("security")]}
    try:
        _tick_event["scan_stats"] = build_scan_stats(cands, _funnel_st_before, st, cfg, opened, planned,
                                                    locals().get("merge_drops") or {})
    except Exception as e:
        _tick_event["scan_stats"] = {"error": f"{type(e).__name__}: {e}"}
    log_event(_tick_event)
    print(f"\nCash {fmt_usd(st['cash_usd'])} | open positions {len(st['open_positions'])} | "
          f"paper equity (net of exit costs) {fmt_usd(equity)}")

    print("\nTop scanned candidates:")
    annotate_sizing(cands, cfg, st)
    print_candidates(cands, args.top or 10)
    print_signal_status(cfg)
    return 0


def cmd_status(cfg, args):
    with state_lock():
        st = load_state(cfg)
        closed_now, warnings = refresh_positions(st, cfg)   # live prices + any exits that trigger
        save_state(st)
    for w in warnings:
        print("  [warn]", w)
    for t in closed_now:
        print(f"  CLOSED {t['symbol']} via {t['reason']} PnL {fmt_usd(t['pnl_usd'])} ({fmt_pct(t['pnl_pct'])})")

    positions = st["open_positions"]
    mkt_value = sum(p["qty"] * p["last_price"] for p in positions)
    net_value = sum(position_value(p, cfg) for p in positions)
    cost = sum(p["cost_usd"] for p in positions)
    equity = st["cash_usd"] + net_value
    start = st.get("starting_balance_usd", cfg["starting_balance_usd"])

    print(f"=== PAPER PORTFOLIO STATUS at {now_iso()} ===")
    print(f"Starting balance : {fmt_usd(start)}")
    print(f"Cash             : {fmt_usd(st['cash_usd'])}")
    print(f"Open positions   : {len(positions)} (cost {fmt_usd(cost)}, market value {fmt_usd(mkt_value)}, "
          f"net of exit costs {fmt_usd(net_value)})")
    upnl = net_value - cost
    print(f"Unrealized PnL   : {fmt_usd(upnl)} ({fmt_pct(upnl / cost * 100 if cost else 0)})")
    print(f"Total equity     : {fmt_usd(equity)} ({fmt_pct((equity / start - 1) * 100)} vs start)")
    print(f"Ticks run        : {st.get('tick_count', 0)}")

    if positions:
        hdr = (f"\n{'#':>3} {'CH':<5} {'SYMBOL':<12} {'ENTRY':>14} {'NOW':>14} {'CHG%':>8} {'PEAK':>14} {'TRAIL':<5} "
               f"{'COST':>8} {'CONVICTION':<10} {'VALUE':>9} {'UPNL':>9}  OPENED")
        print(hdr)
        print("-" * (len(hdr) - 1))
        for p in positions:
            chg = (p["last_price"] / p["market_price_at_entry"] - 1) * 100
            val = position_value(p, cfg)
            print(f"{p['id']:>3} {chain_tag(record_chain(p)):<5} {p['symbol'][:12]:<12} {fmt_price(p['market_price_at_entry']):>14} "
                  f"{fmt_price(p['last_price']):>14} {fmt_pct(chg):>8} {fmt_price(p['peak_price']):>14} "
                  f"{'on' if p.get('trailing_active') else 'off':<5} {fmt_usd(p['cost_usd']):>8} "
                  f"{str(p.get('conviction_tier') or '-'):<10} {fmt_usd(val):>9} {fmt_usd(val - p['cost_usd']):>9}  {p['opened_at']}")
            sec = p.get("security")
            print(f"      {p.get('url') or dex_pair_url(record_chain(p), p.get('pair_address'))}")
            for line in fmt_security_lines(sec, indent="      "):
                print(line)
            if sec:
                print(f"      (security snapshot from entry {sec.get('checked_at')})")
    else:
        print("\nNo open positions.")

    closed = st["closed_trades"]
    realized = sum(t["pnl_usd"] for t in closed)
    wins = sum(1 for t in closed if t["pnl_usd"] > 0)
    wr = f"{wins / len(closed) * 100:.1f}%" if closed else "n/a"
    print(f"\nClosed trades    : {len(closed)} | wins {wins} | losses {len(closed) - wins} | "
          f"win rate {wr} | realized PnL {fmt_usd(realized)}")
    for t in closed[-10:]:
        print(f"   #{t['id']} {chain_tag(record_chain(t)):<5} {t['symbol']:<12} {t['reason']:<13} PnL {fmt_usd(t['pnl_usd'])} "
              f"({fmt_pct(t['pnl_pct'])}) cost {fmt_usd(t['cost_usd'])}"
              + (f" [{t['conviction_tier']}]" if t.get("conviction_tier") else "")
              + f" closed {t['closed_at']}")
    print()
    print_signal_status(cfg)
    for p in positions:
        snap = p.get("entry_snapshot") or {}
        if snap.get("signal_notes") or snap.get("signal_adj"):
            print(f"   #{p['id']} {p['symbol']} at entry: " + (signal_line(snap) or ""))
    return 0


# --------------------------------------------------------------------------- live-readiness scorecard (read-only)
MONITOR_PID_PATH = os.path.join(BASE_DIR, "monitor.pid")
MONITOR_HEARTBEAT_PATH = os.path.join(BASE_DIR, "monitor.heartbeat.json")
EXIT_REASONS = ["TAKE_PROFIT", "PARTIAL_TAKE_PROFIT", "TRAILING_STOP", "RUNNER_TRAILING_STOP", "BREAKEVEN_FLOOR", "PROFIT_FLOOR", "STALE_VOLUME", "STALE_TIME", "STOP_LOSS", "POOL_DRAINED", "POOL_DEAD_NO_QUOTE"]


def _read_jsonl(path: str) -> list:
    out = []
    try:
        with open(path) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    out.append(json.loads(line))
                except ValueError:
                    continue
    except OSError:
        pass
    return out


def watcher_status() -> dict:
    """Read-only check of the 60s exit watcher (PID file + /proc cmdline + heartbeat freshness)."""
    pid = None
    try:
        with open(MONITOR_PID_PATH) as f:
            pid = int(f.read().strip())
    except (OSError, ValueError):
        pid = None
    alive = False
    if pid:
        try:
            os.kill(pid, 0)
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                alive = b"monitor.py" in f.read()
        except (OSError, ProcessLookupError):
            alive = False
    hb = None
    try:
        with open(MONITOR_HEARTBEAT_PATH) as f:
            hb = json.load(f)
    except (OSError, ValueError):
        pass
    age = None
    if hb and hb.get("at"):
        try:
            age = (datetime.now().astimezone() - datetime.fromisoformat(hb["at"])).total_seconds()
        except ValueError:
            age = None
    healthy = bool(alive and hb and hb.get("status") == "ok" and age is not None and age < 300)
    return {"running": alive, "pid": pid if alive else None, "heartbeat": hb, "heartbeat_age_s": age,
            "healthy": healthy}


def compute_scorecard(st: dict, events: list, cfg: dict) -> dict:
    closed = list(st.get("closed_trades") or [])
    start = fnum(st.get("starting_balance_usd"), cfg["starting_balance_usd"])
    cash = fnum(st.get("cash_usd"))
    positions = st.get("open_positions") or []
    net_open = sum(position_value(p, cfg) for p in positions)
    equity = cash + net_open
    wins = [t for t in closed if fnum(t.get("pnl_usd")) > 0]
    losses = [t for t in closed if fnum(t.get("pnl_usd")) <= 0]
    gross_win = sum(fnum(t.get("pnl_usd")) for t in wins)
    gross_loss = -sum(fnum(t.get("pnl_usd")) for t in losses)
    n = len(closed)
    wr = len(wins) / n if n else None
    pf = (gross_win / gross_loss) if gross_loss > 0 else (float("inf") if gross_win > 0 else None)
    avg_win_usd = gross_win / len(wins) if wins else None
    avg_loss_usd = -gross_loss / len(losses) if losses else None
    avg_win_pct = sum(fnum(t.get("pnl_pct")) for t in wins) / len(wins) if wins else None
    avg_loss_pct = sum(fnum(t.get("pnl_pct")) for t in losses) / len(losses) if losses else None
    expectancy = sum(fnum(t.get("pnl_usd")) for t in closed) / n if n else None
    by_reason = {}
    for t in closed:
        r = t.get("reason") or "UNKNOWN"
        d = by_reason.setdefault(r, {"count": 0, "pnl_usd": 0.0, "wins": 0})
        d["count"] += 1
        d["pnl_usd"] += fnum(t.get("pnl_usd"))
        d["wins"] += 1 if fnum(t.get("pnl_usd")) > 0 else 0

    # Drawdown on realized equity after each close (trade history), and on mark-to-market tick equity.
    realized_curve = [start]
    for t in sorted(closed, key=lambda t: str(t.get("closed_at") or "")):
        realized_curve.append(realized_curve[-1] + fnum(t.get("pnl_usd")))
    mtm_curve = [start] + [fnum(e.get("equity_usd")) for e in events
                           if e.get("event") == "TICK" and e.get("equity_usd") is not None] + [equity]

    def max_dd(curve):
        peak, dd_usd, dd_pct = curve[0], 0.0, 0.0
        for v in curve:
            peak = max(peak, v)
            if peak - v > dd_usd:
                dd_usd = peak - v
            if peak > 0 and (peak - v) / peak > dd_pct:
                dd_pct = (peak - v) / peak
        return dd_usd, dd_pct * 100.0

    rdd = max_dd(realized_curve)
    mdd = max_dd(mtm_curve)
    closes_logged = sum(1 for e in events if e.get("event") == "CLOSE")
    return {
        "start": start, "equity": equity, "net_pnl_usd": equity - start,
        "net_pnl_pct": (equity / start - 1.0) * 100.0 if start else 0.0,
        "cash": cash, "open_positions": len(positions), "open_value_net": net_open,
        "closed": n, "wins": len(wins), "losses": len(losses), "win_rate": wr,
        "avg_win_usd": avg_win_usd, "avg_win_pct": avg_win_pct,
        "avg_loss_usd": avg_loss_usd, "avg_loss_pct": avg_loss_pct,
        "profit_factor": pf, "expectancy_usd": expectancy,
        "realized_pnl_usd": sum(fnum(t.get("pnl_usd")) for t in closed),
        "by_reason": by_reason,
        "realized_max_dd_usd": rdd[0], "realized_max_dd_pct": rdd[1],
        "mtm_max_dd_usd": mdd[0], "mtm_max_dd_pct": mdd[1],
        "closes_logged": closes_logged,
    }


def cmd_report(cfg, args):
    """Read-only live-readiness scorecard. Never writes state.json / trades.jsonl."""
    try:
        with open(STATE_PATH) as f:
            st = json.load(f)
    except (OSError, ValueError) as e:
        print(f"Cannot read state.json: {e}", file=sys.stderr)
        return 1
    st.setdefault("open_positions", [])
    st.setdefault("closed_trades", [])
    events = _read_jsonl(TRADES_PATH)
    sc = compute_scorecard(st, events, cfg)
    ws = watcher_status()
    live = (cfg.get("live_trading") or {})
    key_ok = bool(os.environ.get("SOLANA_PRIVATE_KEY", "").strip())
    rpc_ok = bool(os.environ.get("SOLANA_RPC_URL", "").strip())

    def m(v):
        return "n/a" if v is None else fmt_usd(v)

    def pc(v):
        return "n/a" if v is None else f"{v:+.2f}%"

    print(f"=== LIVE-READINESS SCORECARD at {now_iso()} (paper portfolio, read-only) ===")
    print(f"Total equity        : {fmt_usd(sc['equity'])}  (start {fmt_usd(sc['start'])})")
    print(f"Net PnL             : {fmt_usd(sc['net_pnl_usd'])} ({pc(sc['net_pnl_pct'])})")
    print(f"Cash                : {fmt_usd(sc['cash'])}")
    print(f"Open positions      : {sc['open_positions']} (net of exit costs {fmt_usd(sc['open_value_net'])}, "
          f"valued at last recorded prices)")
    print(f"Realized PnL        : {fmt_usd(sc['realized_pnl_usd'])}")
    print()
    wr = "n/a" if sc["win_rate"] is None else f"{sc['win_rate'] * 100:.1f}%"
    print(f"Closed trades       : {sc['closed']} | wins {sc['wins']} | losses {sc['losses']} | win rate {wr}")
    print(f"Avg win             : {m(sc['avg_win_usd'])} ({pc(sc['avg_win_pct'])})")
    print(f"Avg loss            : {m(sc['avg_loss_usd'])} ({pc(sc['avg_loss_pct'])})")
    pf = sc["profit_factor"]
    print(f"Profit factor       : {'n/a' if pf is None else ('inf (no losses)' if pf == float('inf') else f'{pf:.2f}')}")
    print(f"Expectancy / trade  : {m(sc['expectancy_usd'])}")
    print()
    print("Exits by reason:")
    reasons = EXIT_REASONS + [r for r in sc["by_reason"] if r not in EXIT_REASONS]
    for r in reasons:
        d = sc["by_reason"].get(r, {"count": 0, "pnl_usd": 0.0, "wins": 0})
        print(f"   {r:<16} {d['count']:>3}  wins {d['wins']:>2}  PnL {fmt_usd(d['pnl_usd'])}")
    print()
    print(f"Max drawdown        : realized (closed trades) {fmt_usd(sc['realized_max_dd_usd'])} "
          f"({sc['realized_max_dd_pct']:.2f}%) | mark-to-market (tick equity) {fmt_usd(sc['mtm_max_dd_usd'])} "
          f"({sc['mtm_max_dd_pct']:.2f}%)")
    if sc["closes_logged"] != sc["closed"]:
        print(f"   [note] trades.jsonl has {sc['closes_logged']} CLOSE events vs {sc['closed']} closed trades in state.json")

    pf_ok = pf is not None and pf >= 1.3
    checks = [
        (sc["closed"] >= 25, f"closed trades >= 25 (now {sc['closed']})"),
        (sc["win_rate"] is not None and sc["win_rate"] >= 0.5,
         f"win rate >= 50% (now {wr})"),
        (pf_ok, f"profit factor >= 1.3 (now {'n/a' if pf is None else ('inf' if pf == float('inf') else f'{pf:.2f}')})"),
        (sc["net_pnl_usd"] > 0, f"positive net equity vs start (now {fmt_usd(sc['net_pnl_usd'])})"),
        (ws["healthy"], "60s exit watcher running and healthy"
         + (f" (pid {ws['pid']}, last cycle {int(ws['heartbeat_age_s'])}s ago)" if ws["running"] and ws["heartbeat_age_s"] is not None
            else (" (running, no fresh heartbeat)" if ws["running"] else " (not running)"))),
        (key_ok and rpc_ok, "live wallet/RPC secrets configured (SOLANA_PRIVATE_KEY "
         + ("set" if key_ok else "missing") + ", SOLANA_RPC_URL " + ("set" if rpc_ok else "missing") + ")"),
    ]
    print()
    print("Go / No-Go checklist for live evaluation (tomorrow evening):")
    for ok, label in checks:
        print(f"   [{'PASS' if ok else 'FAIL'}] {label}")
    print(f"   [INFO] live_trading.enabled = {json.dumps(live.get('enabled'))} (live stays locked until you explicitly enable it)")
    go = all(ok for ok, _ in checks)
    print(f"\nREADINESS: {'GO' if go else 'NO-GO'} ({sum(ok for ok, _ in checks)}/{len(checks)} checks passed)")
    return 0


def cmd_reset(cfg, args):
    with state_lock():
        st = fresh_state(cfg)
        save_state(st)
    log_event({"event": "RESET", "cash_usd": st["cash_usd"]})
    print(f"State reset: cash {fmt_usd(st['cash_usd'])}, no open positions, no closed trades.")
    return 0


def _live(cmd):
    def run(cfg, args):
        import live_executor
        return getattr(live_executor, cmd)(cfg, args, sys.modules[__name__])
    return run


def main(argv=None):
    ap = argparse.ArgumentParser(description="Solana memecoin paper trader (live DexScreener data, no real orders)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("scan", help="scan and rank live Solana candidates")
    s.add_argument("--top", type=int, default=None, help="rows to print")
    t = sub.add_parser("tick", help="update positions, apply exits, open new paper positions")
    t.add_argument("--top", type=int, default=None, help="candidate rows to print")
    sub.add_parser("status", help="show paper portfolio with live prices")
    sub.add_parser("reset", help="reset state.json to starting balance")
    sub.add_parser("report", help="read-only live-readiness scorecard (win rate, profit factor, drawdown, Go/No-Go)")
    xb = sub.add_parser("update-x-buzz", help="merge X buzz entries (JSON file or stdin) into x_buzz_cache.json")
    xb.add_argument("--file", default=None, help="JSON file with entries (default: read stdin)")
    xb.add_argument("--replace", action="store_true", help="replace the cache instead of merging")
    sub.add_parser("x-buzz-status", help="show fresh / expired entries in x_buzz_cache.json")
    sub.add_parser("live-check", help="read-only check of live Jupiter execution prerequisites and safety locks")
    sub.add_parser("live-tick", help="LIVE trading tick (refuses unless both safety locks + wallet/RPC env are set)")
    sub.add_parser("live-status", help="show live wallet balances and live_state.json positions")
    args = ap.parse_args(argv)
    cfg = load_config()
    if args.cmd not in ("report", "update-x-buzz", "x-buzz-status") and not os.path.exists(TRADES_PATH):
        open(TRADES_PATH, "a").close()
    handlers = {"scan": cmd_scan, "tick": cmd_tick, "status": cmd_status, "reset": cmd_reset, "report": cmd_report,
                "live-check": _live("cmd_live_check"), "live-tick": _live("cmd_live_tick"),
                "live-status": _live("cmd_live_status"),
                "update-x-buzz": cmd_update_x_buzz, "x-buzz-status": cmd_x_buzz_status}
    try:
        return handlers[args.cmd](cfg, args)
    except ApiError as e:
        print(f"Market data error: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
