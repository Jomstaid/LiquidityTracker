#!/usr/bin/env python3
"""
Token liquidity tracker.

Watches the token's liquidity pools on BSC for on-chain liquidity
add/remove events and sends a Telegram alert with the USD amount,
current token price and market cap (FDV).

Tracked pools:
  - PancakeSwap V3  {SYM}/USDT 1%   (Mint / Burn events on the pool contract)
  - Uniswap V4      {SYM}/USDT 87%  (ModifyLiquidity events on the PoolManager)

On first start it walks the chain back to index the pools' liquidity
history (cached in state.json), so the dashboard shows the real last
liquidity transaction even before the bot was running.

Price / FDV / pool reserves come from the GeckoTerminal API.

Setup: see README.md. Config is read from .env next to this file.
"""

import os
import sys
import json
import time
import math
import threading
from concurrent.futures import ThreadPoolExecutor
import requests

# ------------------------------------------------------------------ config

def _load_env(path=".env"):
    if not os.path.exists(path):
        return
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))

_load_env()

BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
CHAT_ID = os.environ.get("CHAT_ID", "")
SCAN_INTERVAL = float(os.environ.get("SCAN_INTERVAL")
                      or os.environ.get("POLL_INTERVAL", "2"))
POLL_INTERVAL = SCAN_INTERVAL          # legacy name kept for dashboard text
STATS_TTL = 90                          # seconds before pool stats refresh
_stats_cache = {"t": 0.0, "data": {}}
MIN_ALERT_USD = float(os.environ.get("MIN_ALERT_USD", "0"))
BSCSCAN_KEY = os.environ.get("BSCSCAN_API_KEY", "")   # optional: instant history index

TG_API = f"https://api.telegram.org/bot{BOT_TOKEN}"

# ------------------------------------------------------------------ chain data

TOKEN = "0xEF7249d409952CAa610364f886F3850cb8E801e4"   # token address
SYM = os.environ.get("TOKEN_SYMBOL", "TOKEN")
USDT = "0x55d398326f99059ff775485246999027b3197955"
DEC_TOK, DEC_USDT = 18, 18

V3_POOL = "0x3c38f5ca45b34620cee7bcdf0fd457ff51240f6b"       # PancakeSwap V3
V4_POOL_ID = "0x112836cabf9f6a6121aeaf3e4a08536ee8c542bd4f346924dc5521f6126f1a3c"
V4_MANAGER = "0x28e2Ea090877bF75740558f6BFB36A5ffeE9e9dF"    # Uniswap V4 PoolManager
PCS_V2_FACTORY = "0xcA143Ce32Fe78f1f7019d7d551a6402fC5350c73"  # PancakeSwap V2
PCS_V3_FACTORY = "0x0BFbCF9fa4f9C56B0F40a671Ad40E0805A091865"  # PancakeSwap V3
TOK_PAD = "0x000000000000000000000000" + TOKEN[2:].lower()

# event topic hashes (keccak256 of the event signature)
TOPIC_V3_MINT = "0x7a53080ba414158be7ec69b987b5fb7d07dee101fe85488f0853ae16239d0bde"
TOPIC_V3_BURN = "0x0c396cd989a39f4459b5fa1aed6a9a8dcdbc45908acfd67e028cd568da98982c"
TOPIC_V4_MODIFY = "0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec"
TOPIC_PAIR_CREATED = "0x0d3648bd0f6ba80134a33ba9275ac585d9d315f0ad8355cddefde31afa28d0e9"
TOPIC_POOL_CREATED = "0x783cca1c0412dd0d695e784568c96da2e9c22ff989357a2e8b1d9b2b4e6b7118"

GT_POOLS_URL = f"https://api.geckoterminal.com/api/v2/networks/bsc/tokens/{TOKEN}/pools"
SQD_STREAM = "https://portal.sqd.dev/datasets/binance-mainnet/stream"

RPCS = [
    "https://bsc-rpc.publicnode.com",
    "https://1rpc.io/bnb",
    "https://56.rpc.thirdweb.com",
]

# archive-capable endpoints for deep history (thirdweb serves old logs)
ARCHIVE_RPCS = [
    "https://56.rpc.thirdweb.com",
    "https://bsc-rpc.publicnode.com",
    "https://1rpc.io/bnb",
]

MAX_RANGE = 9_999           # publicnode eth_getLogs limit for older ranges
HISTORY_DEPTH = 12_000_000  # ~104 days; V3 pool creation is ~8.9M blocks back

notifications_on = True
last_block = 0
start_time = time.time()

STATE_FILE = "state.json"
events = []                 # liquidity events, newest first: {added, usd, tok, usdt, tx, block, ts, pool, pool_key}
scanned_head = 0            # highest block scanned for live events
index_floor = 0             # deepest block reached by the history indexer
index_done = False          # True once the whole history range was walked


def load_state():
    global events, scanned_head, index_floor, index_done
    try:
        d = json.load(open(STATE_FILE, encoding="utf-8"))
        events = d.get("events") or []
        for e in events:
            if "tok" not in e:
                for k in list(e):
                    if k.startswith("em"):
                        e["tok"] = e.pop(k)
        scanned_head = int(d.get("scanned_head") or 0)
        index_floor = int(d.get("index_floor") or 0)
        index_done = bool(d.get("index_done"))
    except Exception:
        events, scanned_head, index_floor, index_done = [], 0, 0, False


def save_state():
    try:
        tmp = STATE_FILE + ".tmp"
        json.dump({"events": events[:20], "scanned_head": scanned_head,
                   "index_floor": index_floor, "index_done": index_done},
                  open(tmp, "w", encoding="utf-8"))
        os.replace(tmp, STATE_FILE)      # atomic: no torn writes on crash
    except Exception:
        pass

# ------------------------------------------------------------------ helpers

def rpc(method, params, urls=None):
    """Call a JSON-RPC method, falling back across public BSC endpoints."""
    for url in (urls or RPCS):
        try:
            r = requests.post(url, json={
                "jsonrpc": "2.0", "id": 1, "method": method, "params": params,
            }, timeout=6)
            out = r.json()
            if "result" in out:
                return out["result"]
        except Exception:
            continue
    return None


def block_number():
    r = rpc("eth_blockNumber", [])
    return int(r, 16) if r else None


def block_ts(n):
    r = rpc("eth_getBlockByNumber", [hex(n), False])
    return int(r["timestamp"], 16) if r else 0


def _logs_query(fb, tb):
    return [{
        "address": [V3_POOL, V4_MANAGER],
        "topics": [[TOPIC_V3_MINT, TOPIC_V3_BURN, TOPIC_V4_MODIFY]],
        "fromBlock": hex(fb),
        "toBlock": hex(tb),
    }]


def get_logs_raw(from_block, to_block):
    """One getLogs call covering both pools (V3 Mint/Burn + V4 ModifyLiquidity)."""
    return rpc("eth_getLogs", _logs_query(from_block, to_block)) or []


def get_logs_adaptive(fb, tb):
    """All matching logs in [fb, tb] via archive RPC; splits to fit limits."""
    logs, span, pos = [], 999, fb   # thirdweb caps log scans at ~1000 blocks
    while pos <= tb:
        end = min(pos + span - 1, tb)
        res = rpc("eth_getLogs", _logs_query(pos, end), urls=ARCHIVE_RPCS)
        if res is None:                     # all RPCs rejected -> shrink window
            span = max(1, span // 2)
            if span < 8:
                print(f"getLogs failed around block {pos}, skipping")
                pos += 64
                span = 999
            continue
        logs += res
        pos = end + 1
    return logs


V3_LIQ_SELECTOR = "0x1a686502"   # liquidity()


def _pool_liquidity(block, tries=6):
    """Archive eth_call of the V3 pool's active liquidity at a block."""
    for i in range(tries):
        r = rpc("eth_call", [{"to": V3_POOL, "data": V3_LIQ_SELECTOR},
                             hex(block)], urls=ARCHIVE_RPCS)
        if r is not None:
            return int(r, 16) if r != "0x" else 0
        time.sleep(1.5 * (i + 1))
    return None


def _liquidity_transitions(lo, hi, samples=32):
    """Blocks where the V3 pool's active liquidity() changed (Mint/Burn or
    tick crossings). Bisection: ~samples + ~22 calls per transition."""
    pts = [lo + i * (hi - lo) // samples for i in range(samples + 1)]
    vals = [_pool_liquidity(b) for b in pts]
    trans = []
    for i in range(len(pts) - 1):
        a, c, va, vc = pts[i], pts[i + 1], vals[i], vals[i + 1]
        if va is None or vc is None or va == vc:
            continue
        while c - a > 1:
            m = (a + c) // 2
            vm = _pool_liquidity(m)
            if vm is None:
                break           # RPC exhausted; give up on this interval
            if vm == va:
                a = m
            else:
                c = m
        trans.append(c)
    return trans


def _creation_block(lo, hi):
    """First block where the pool contract has code (binary search)."""
    def has_code(b):
        for _ in range(6):
            r = rpc("eth_getCode", [V3_POOL, hex(b)], urls=ARCHIVE_RPCS)
            if r is not None:
                return len(r) > 4
            time.sleep(1.5)
        return None
    if has_code(lo):
        return lo
    while hi - lo > 1:
        m = (lo + hi) // 2
        c = has_code(m)
        if c is None:
            continue
        if c:
            hi = m
        else:
            lo = m
    return hi


def _block_pool_logs(block, tries=6):
    """Pool-emitted logs in one block via eth_getBlockReceipts — works on
    archive nodes even when ranged eth_getLogs is rate-limited."""
    for i in range(tries):
        res = rpc("eth_getBlockReceipts", [hex(block)], urls=ARCHIVE_RPCS)
        if res is not None:
            out = []
            for r_ in res:
                for lg in r_.get("logs", []):
                    if lg["address"].lower() in (V3_POOL.lower(),
                                                 V4_MANAGER.lower()):
                        lg["transactionHash"] = r_.get("transactionHash")
                        out.append(lg)
            return out
        time.sleep(1.5 * (i + 1))
    return []


def scan_logs(from_block, to_block):
    """Live-scan variant: clamp range (1rpc only allows 50 blocks)."""
    if to_block - from_block > 50:
        from_block = to_block - 50
    return get_logs_raw(from_block, to_block)


def word(hex_data, i):
    """Return 32-byte word i of ABI-encoded log data as a signed int."""
    v = int(hex_data[2 + i * 64: 2 + (i + 1) * 64], 16)
    return v - (1 << 256) if v >= (1 << 255) else v


def get_pool_stats():
    """GeckoTerminal: {pool_address_lower: attributes} for the token's pools."""
    try:
        r = requests.get(GT_POOLS_URL, timeout=10)
        data = r.json().get("data") or []
        return {p["attributes"]["address"].lower(): p["attributes"] for p in data}
    except Exception:
        return {}


def fmt_usd(v):
    return f"${v:,.2f}" if abs(v) < 1_000_000 else f"${v / 1_000_000:,.2f}M"


def fmt_num(v):
    if v == 0:
        return "0"
    if abs(v) < 0.01:
        return f"{v:,.6f}".rstrip("0").rstrip(".")
    return f"{v:,.2f}"


def fmt_when(ts):
    return time.strftime("%d %b %Y · %H:%M", time.localtime(ts)) if ts else "?"


# --------------------------------------------------------------- telegram

def send(text, kb=None):
    if not CHAT_ID:
        return None
    body = {
        "chat_id": CHAT_ID,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if kb:
        body["reply_markup"] = kb
    for attempt in range(3):
        try:
            r = requests.post(f"{TG_API}/sendMessage", json=body, timeout=10)
            return (r.json().get("result") or {}).get("message_id")
        except Exception as e:
            if attempt == 2:
                print(f"telegram send failed: {e}")
            time.sleep(2 * (attempt + 1))
    return None


def edit(message_id, text, kb=None):
    body = {
        "chat_id": CHAT_ID,
        "message_id": message_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if kb:
        body["reply_markup"] = kb
    try:
        requests.post(f"{TG_API}/editMessageText", json=body, timeout=10)
    except Exception:
        pass


def answer_cb(cb_id):
    try:
        requests.post(f"{TG_API}/answerCallbackQuery",
                      json={"callback_query_id": cb_id}, timeout=10)
    except Exception:
        pass


def menu_kb():
    return {"inline_keyboard": [
        [{"text": "🔄 Refresh", "callback_data": "refresh"},
         {"text": "📜 History", "callback_data": "history"}],
        [{"text": "🧪 Test alert", "callback_data": "test"},
         {"text": "🔍 BscScan", "url": f"https://bscscan.com/token/{TOKEN}"}],
    ]}


def dashboard_text():
    """Single all-in-one panel: status + both pool prices + last liquidity tx."""
    stats = fresh_stats()
    up = int(time.time() - start_time)
    h, m = up // 3600, (up % 3600) // 60
    parts = [
        f"⚙️ <b>{SYM} LIQUIDITY TRACKER</b>\n",
        f"🟢 Alerts ON   ·   every {SCAN_INTERVAL:g}s   ·   block {last_block:,}",
        f"Uptime: {h}h {m}m\n",
    ]
    for key, label in ((V3_POOL.lower(), "PancakeSwap V3"),
                       (V4_POOL_ID.lower(), "Uniswap V4")):
        a = stats.get(key)
        if a:
            parts.append(
                f"📊 <b>{label}</b>\n"
                f"├ Price: <b>${a['token_price_usd']}</b>\n"
                f"├ FDV: {fmt_usd(float(a['fdv_usd']))}\n"
                f"└ TVL: {fmt_usd(float(a['reserve_in_usd']))}"
            )
        else:
            parts.append(f"📊 <b>{label}</b>\n└ stats unavailable")
    if events:
        e = events[0]
        icon = "🟢" if e["added"] else "🔴"
        act = "+ ADDED" if e["added"] else "- REMOVED"
        parts.append(
            f"🕐 <b>Last liquidity tx</b>\n"
            f"├ {icon} {act} ≈ {fmt_usd(e['usd'])} · {e['pool']}\n"
            f"├ {fmt_when(e['ts'])}\n"
            f"└ <a href=\"https://bscscan.com/tx/{e['tx']}\">view tx</a>"
        )
    else:
        tail = "none found in full history" if index_done else "indexing..."
        parts.append(f"🕐 <b>Last liquidity tx</b>\n└ {tail}")
    return "\n".join(parts)


def status_text():
    up = int(time.time() - start_time)
    h, m = up // 3600, (up % 3600) // 60
    return (
        "📊 <b>STATUS</b>\n\n"
        f"Alerts: 🟢 ON\n"
        f"Last block scanned: {last_block:,}\n"
        f"Events indexed: {len(events)}\n"
        f"Uptime: {h}h {m}m\n"
        f"Min alert: {fmt_usd(MIN_ALERT_USD)}"
    )


def history_text():
    if not events:
        return "📜 <b>LIQUIDITY HISTORY</b>\n\nNo events found yet."
    lines = ["📜 <b>LIQUIDITY HISTORY</b>\n"]
    for e in events[:10]:
        icon = "🟢" if e["added"] else "🔴"
        act = "+ ADD" if e["added"] else "- REMOVE"
        lines.append(
            f"{icon} <b>{act}</b> ≈ {fmt_usd(e['usd'])} · {e['pool']}\n"
            f"   {fmt_when(e['ts'])} · "
            f"<a href=\"https://bscscan.com/tx/{e['tx']}\">tx</a>"
        )
    return "\n".join(lines)


# ------------------------------------------------------- liquidity math (V4)

def v4_amounts(liquidity_delta, tick_lower, tick_upper, tick_now):
    """Token0/token1 amounts for a V4 (V3-style) liquidity delta at tick_now."""
    L = abs(liquidity_delta)
    sa, sb = 1.0001 ** (tick_lower / 2), 1.0001 ** (tick_upper / 2)
    sp = 1.0001 ** (tick_now / 2)
    if tick_now <= tick_lower:
        return L * (sb - sa) / (sa * sb), 0.0
    if tick_now >= tick_upper:
        return 0.0, L * (sb - sa)
    return L * (sb - sp) / (sp * sb), L * (sp - sa)


def current_tick(price_quote_per_base):
    """Pool tick from the human price of currency1 (token) in currency0 (USDT)."""
    if not price_quote_per_base or price_quote_per_base <= 0:
        return 0
    raw = price_quote_per_base * 10 ** (DEC_TOK - DEC_USDT)
    return math.log(raw) / math.log(1.0001)


# ------------------------------------------------------------------ events

def decode_log(log, stats):
    """Turn a raw log into an event dict, or None if not one of ours."""
    addr = log["address"].lower()
    d = log["data"]
    t0 = log["topics"][0].lower()
    if addr == V3_POOL.lower():
        if t0 not in (TOPIC_V3_MINT.lower(), TOPIC_V3_BURN.lower()):
            return None            # Swap/Initialize/Collect etc are not LP events
        added = t0 == TOPIC_V3_MINT.lower()
        # PCS V3 Mint data = (sender, amount, amount0, amount1): sender is
        # non-indexed so amounts sit at words 2-3; Burn has no sender word.
        off = 1 if added else 0
        usdt_amt = word(d, 1 + off) / 10 ** DEC_USDT    # token0 = USDT
        tok_amt = word(d, 2 + off) / 10 ** DEC_TOK    # token1
        pool_key, name = V3_POOL.lower(), "PancakeSwap V3"
    elif addr == V4_MANAGER.lower() and \
            t0 == TOPIC_V4_MODIFY.lower() and \
            len(log["topics"]) > 1 and log["topics"][1].lower() == V4_POOL_ID.lower():
        tick_lo, tick_hi, liq_delta = word(d, 0), word(d, 1), word(d, 2)
        added = liq_delta > 0
        pool_key, name = V4_POOL_ID.lower(), "Uniswap V4"
        a = stats.get(pool_key, {})
        t_now = current_tick(float(a.get("base_token_price_quote_token") or 0))
        amt0, amt1 = v4_amounts(liq_delta, tick_lo, tick_hi, t_now)
        usdt_amt = amt0 / 10 ** DEC_USDT                # currency0 = USDT
        tok_amt = amt1 / 10 ** DEC_TOK                # currency1
    else:
        return None
    a = stats.get(pool_key, {})
    tok_usd = float(a.get("token_price_usd") or 0)
    usdt_usd = float(a.get("quote_token_price_usd") or 1)
    return {
        "added": added,
        "usd": usdt_amt * usdt_usd + tok_amt * tok_usd,
        "tok": tok_amt, "usdt": usdt_amt,
        "tx": log["transactionHash"],
        "block": int(log["blockNumber"], 16),
        "pool": name, "pool_key": pool_key,
    }


def _push_event(ev):
    if ev["tx"] in {e["tx"] for e in events}:
        return
    events.insert(0, ev)
    del events[20:]
    save_state()


def _sqd_query(log_filters, lo, hi):
    """One SQD chunk; response is size-capped (~7k blocks) so callers must
    paginate. Returns ([(bn, ts, log)], last_block) or (None, 0) on failure."""
    body = {
        "type": "evm", "fromBlock": lo, "toBlock": hi,
        "logs": log_filters,
        "fields": {
            "log": {"logIndex": True, "transactionHash": True, "address": True,
                    "data": True, "topics": True},
            "block": {"number": True, "timestamp": True},
        },
    }
    for attempt in range(10):
        try:
            r = requests.post(SQD_STREAM, json=body, timeout=90)
            if r.status_code == 200 and '"error"' not in r.text[:400]:
                out, lastb = [], 0
                for line in r.text.strip().splitlines():
                    b = json.loads(line)
                    lastb = b["header"]["number"]
                    for lg in b.get("logs", []):
                        lg["blockNumber"] = hex(lastb)
                        out.append((lastb, b["header"]["timestamp"], lg))
                return out, lastb
        except Exception:
            pass
        time.sleep(3 + attempt * 2)
    return None, 0


def sqd_logs(log_filters, lo, hi):
    """All matching logs in [lo, hi] via the free SQD archive, paginating
    through its response-size cap. Returns [(bn, ts, log)] or None on stall."""
    out, pos, stalls = [], lo, 0
    while pos <= hi and stalls < 3:
        chunk, lastb = _sqd_query(log_filters, pos, hi)
        if not lastb or lastb < pos:
            stalls += 1
            time.sleep(10)
            continue
        stalls = 0
        out += chunk
        pos = lastb + 1
        if pos % 1_000_000 < 8_000:
            print(f"sqd indexing... reached block {lastb:,} ({len(out)} events)")
    return out if pos > hi else None


def scan_range(fb, tb, stats):
    """Decode all our events in [fb, tb] (window size handled adaptively)."""
    out = []
    for log in get_logs_adaptive(fb, tb):
        ev = decode_log(log, stats)
        if ev:
            out.append(ev)
    return out


def _scan_window(fb, tb):
    """Two targeted queries per window: V3 pool Mint/Burn + V4 poolId Modify."""
    logs = []
    queries = [
        {"address": V3_POOL, "topics": [[TOPIC_V3_MINT, TOPIC_V3_BURN]],
         "fromBlock": hex(fb), "toBlock": hex(tb)},
        {"address": V4_MANAGER, "topics": [TOPIC_V4_MODIFY, V4_POOL_ID],
         "fromBlock": hex(fb), "toBlock": hex(tb)},
    ]
    for q in queries:
        for attempt in range(3):                # retries for rate limits
            r = rpc("eth_getLogs", [q], urls=ARCHIVE_RPCS)
            if r is not None:
                logs += r
                break
            time.sleep(0.6 * (attempt + 1))
    return logs


def bscscan_logs(address, topic0, topic1=None):
    """Full history via Etherscan V2 API when BSCSCAN_API_KEY is set."""
    if not BSCSCAN_KEY:
        return None
    url = ("https://api.etherscan.io/v2/api?chainid=56&module=logs&action=getLogs"
           f"&fromBlock=0&toBlock=latest&address={address}&topic0={topic0}"
           f"&apikey={BSCSCAN_KEY}")
    if topic1:
        url += f"&topic1={topic1}&topic0_1_opr=and"
    try:
        r = requests.get(url, timeout=20).json()
        res = r.get("result")
        return res if isinstance(res, list) else None
    except Exception:
        return None


def _ts_logs(logs, stats):
    seen = {e["tx"] for e in events}
    for log in logs:
        ev = decode_log(log, stats)
        if ev and ev["tx"] not in seen:
            ev["ts"] = block_ts(ev["block"])
            events.append(ev)
            seen.add(ev["tx"])


def backfill():
    """Walk the pools' history; resumable via index_floor in state.json."""
    global scanned_head, index_floor, index_done
    head = block_number()
    stats = get_pool_stats()

    if BSCSCAN_KEY:
        # fast path: three API calls cover the whole history
        for t0 in (TOPIC_V3_MINT, TOPIC_V3_BURN):
            _ts_logs(bscscan_logs(V3_POOL, t0) or [], stats)
        _ts_logs(bscscan_logs(V4_MANAGER, TOPIC_V4_MODIFY, V4_POOL_ID) or [], stats)
        index_done = True
    else:
        # primary: paginated SQD public archive - full history, ~7k
        # blocks per chunk, proven complete for this pool
        logs = sqd_logs([
            {"address": [V3_POOL],
             "topic0": [TOPIC_V3_MINT, TOPIC_V3_BURN]},
            {"address": [V4_MANAGER],
             "topic0": [TOPIC_V4_MODIFY], "topic1": [V4_POOL_ID]},
        ], head - HISTORY_DEPTH, head)
        if logs is not None:
            for _, ts, lg in logs:
                ev = decode_log(lg, stats)
                if ev:
                    ev["ts"] = ts
                    _push_event(ev)
            index_done = True
        else:
            # fallback: bisect liquidity() + creation scan + resumable
            # RPC walk (archive getLogs capped at ~1000-block windows)
            trans = _liquidity_transitions(head - HISTORY_DEPTH, head)
            print(f"{len(trans)} liquidity transitions found")
            check = list(trans)
            cb = _creation_block(head - HISTORY_DEPTH, head)
            if cb:                      # creation mint can sit out-of-range,
                check += list(range(cb, cb + 10))   # invisible to liquidity()
            for tb in check:
                for lg in _block_pool_logs(tb):
                    ev = decode_log(lg, stats)
                    if ev:
                        ev["ts"] = block_ts(int(lg["blockNumber"], 16))
                        _push_event(ev)

            lo = cb or (head - HISTORY_DEPTH)
            hi = index_floor or head
            while hi > lo:
                fb = max(lo, hi - 999)
                for lg in _scan_window(fb, hi):
                    ev = decode_log(lg, stats)
                    if ev:
                        ev["ts"] = block_ts(ev["block"])
                        _push_event(ev)
                index_floor = fb - 1
                hi = fb - 1
                if (head - index_floor) % 100_000 < 1_000:
                    save_state()
                    pct = 100 * (head - index_floor) / (head - lo)
                    print(f"deep indexing... {pct:.0f}% ({len(events)} events)")
            index_done = True

    events.sort(key=lambda e: e["block"], reverse=True)
    del events[20:]
    scanned_head = head
    save_state()
    print(f"history indexed: {len(events)} events")


def fill_gap(to_block):
    """Catch events missed while the bot was offline."""
    global scanned_head
    if scanned_head >= to_block:
        return
    stats = get_pool_stats()
    for ev in scan_range(scanned_head + 1, to_block, stats):
        ev["ts"] = block_ts(ev["block"])
        _push_event(ev)
        if ev["usd"] >= MIN_ALERT_USD:
            alert(ev, stats)
    scanned_head = to_block
    save_state()


# ------------------------------------------------------------------ alerts

def fresh_stats(force=False):
    """Pool stats cached STATS_TTL seconds so alerts send without waiting
    on GeckoTerminal."""
    if force or time.time() - _stats_cache["t"] > STATS_TTL:
        try:
            s = get_pool_stats()
            if s:
                _stats_cache["t"], _stats_cache["data"] = time.time(), s
        except Exception:
            pass
    return _stats_cache["data"]


def alert(ev, stats, test=False):
    a = stats.get(ev["pool_key"], {})
    price = a.get("token_price_usd", "?")
    fdv = float(a.get("fdv_usd") or 0)
    reserve = float(a.get("reserve_in_usd") or 0)
    icon, action, sign = ("🟢", "LIQUIDITY ADDED", "+") if ev["added"] \
        else ("🔴", "LIQUIDITY REMOVED", "-")
    if test:
        action += " · TEST"
    send(
        f"{icon} <b>{action}</b> · {ev['pool']}\n\n"
        f"<b>{sign}≈ {fmt_usd(ev['usd'])}</b>\n"
        f"├ {fmt_num(ev['tok'])} {SYM}\n"
        f"└ {fmt_num(ev['usdt'])} USDT\n\n"
        f"Price: <b>${price}</b>\n"
        f"FDV: {fmt_usd(fdv)}  ·  Pool TVL: {fmt_usd(reserve)}\n\n"
        f"<a href=\"https://bscscan.com/tx/{ev['tx']}\">View transaction</a>",
        kb={"inline_keyboard": [[
            {"text": "🔍 View on BscScan", "url": f"https://bscscan.com/tx/{ev['tx']}"},
        ]]},
    )


def factory_logs(fb, tb):
    """PairCreated/PoolCreated events on the PancakeSwap factories with {SYM}
    as token0 or token1 -> a new (real) pool being deployed."""
    out = []
    for q in (
        {"address": PCS_V2_FACTORY, "topics": [TOPIC_PAIR_CREATED, TOK_PAD],
         "fromBlock": hex(fb), "toBlock": hex(tb)},
        {"address": PCS_V2_FACTORY, "topics": [TOPIC_PAIR_CREATED, None, TOK_PAD],
         "fromBlock": hex(fb), "toBlock": hex(tb)},
        {"address": PCS_V3_FACTORY, "topics": [TOPIC_POOL_CREATED, TOK_PAD],
         "fromBlock": hex(fb), "toBlock": hex(tb)},
        {"address": PCS_V3_FACTORY, "topics": [TOPIC_POOL_CREATED, None, TOK_PAD],
         "fromBlock": hex(fb), "toBlock": hex(tb)},
    ):
        r = rpc("eth_getLogs", [q])
        if r:
            out += r
    return out


def scan(fb, tb):
    """Live scan of new blocks; records + alerts on new events."""
    global last_block
    stats = None  # lazy: only hit GeckoTerminal when an event fires

    for log in factory_logs(fb, tb):
        is_v3 = log["address"].lower() == PCS_V3_FACTORY.lower()
        dex = "PancakeSwap V3" if is_v3 else "PancakeSwap V2"
        d = log["data"][2:]
        pair = "0x" + (d[88:128] if is_v3 else d[24:64])
        print(f"NEW POOL {dex} {pair} tx={log['transactionHash']}")
        send(
            f"🆕 <b>NEW {SYM} POOL CREATED</b>\n\n"
            f"{dex} pair: <code>{pair}</code>\n\n"
            f"Watch for liquidity being added.\n"
            f"<a href=\"https://bscscan.com/tx/{log['transactionHash']}\">View transaction</a>",
            kb={"inline_keyboard": [[
                {"text": "🔍 View on BscScan",
                 "url": f"https://bscscan.com/tx/{log['transactionHash']}"},
            ]]},
        )

    for log in scan_logs(fb, tb):
        if stats is None:
            stats = fresh_stats()
        ev = decode_log(log, stats)
        if not ev:
            continue
        ev["ts"] = int(time.time())
        _push_event(ev)
        print(f"{'ADD' if ev['added'] else 'REMOVE'} {ev['pool']}: "
              f"{fmt_usd(ev['usd'])} tx={ev['tx']}")
        if ev["usd"] >= MIN_ALERT_USD:
            alert(ev, stats)
    last_block = tb


# --------------------------------------------------------------- commands & buttons

def cmd_price():
    stats = fresh_stats()
    if not stats:
        send("⚠️ GeckoTerminal unavailable right now.")
        return
    parts = []
    for key, label in ((V3_POOL.lower(), "PancakeSwap V3"),
                       (V4_POOL_ID.lower(), "Uniswap V4")):
        a = stats.get(key)
        if not a:
            continue
        parts.append(
            f"<b>{label}</b>\n"
            f"├ Price: <b>${a['token_price_usd']}</b>\n"
            f"├ FDV: {fmt_usd(float(a['fdv_usd']))}\n"
            f"└ TVL: {fmt_usd(float(a['reserve_in_usd']))}"
        )
    send(f"💲 <b>{SYM} PRICE</b>\n\n" + "\n\n".join(parts))


def _save_chat_id(cid):
    """Persist the linked chat id into .env so restarts keep it."""
    path = ".env"
    lines = []
    if os.path.exists(path):
        lines = [l for l in open(path, encoding="utf-8").read().splitlines()
                 if not l.startswith("CHAT_ID=")]
    lines.append(f"CHAT_ID={cid}")
    open(path, "w", encoding="utf-8").write("\n".join(lines) + "\n")


def poll_updates(offset):
    """Long-poll: server holds the request and returns instantly on input."""
    global notifications_on, CHAT_ID
    try:
        r = requests.get(f"{TG_API}/getUpdates",
                         params={"offset": offset, "timeout": 25},
                         timeout=35)
        updates = r.json().get("result", [])
    except Exception:
        time.sleep(2)
        return offset

    for u in updates:
        offset = u["update_id"] + 1

        # ---- inline buttons ----
        cb = u.get("callback_query")
        if cb:
            answer_cb(cb["id"])
            chat = str((cb.get("message") or {}).get("chat", {}).get("id") or "")
            if chat != str(CHAT_ID):
                continue
            mid = cb["message"]["message_id"]
            data = cb.get("data")
            if data == "refresh":
                edit(mid, dashboard_text(), menu_kb())
            elif data == "history":
                send(history_text(), menu_kb())
            elif data == "test":
                alert({"added": True, "usd": 12450.0, "tok": 340_000.0,
                       "usdt": 6230.0, "tx": "0x" + "0" * 64,
                       "pool": f"{SYM}/USDT (PancakeSwap V3)",
                       "pool_key": V3_POOL.lower()},
                      fresh_stats(), test=True)
            elif data == "status":
                send(status_text(), menu_kb())
            continue

        # ---- text messages ----
        msg = u.get("message") or {}
        chat = str(msg.get("chat", {}).get("id") or "")
        if not CHAT_ID and chat:
            CHAT_ID = chat
            _save_chat_id(chat)
            print(f"linked chat id {chat}")
            send(dashboard_text(), menu_kb())
            continue
        if chat != str(CHAT_ID):
            continue

        cmd = (msg.get("text") or "").strip().lower().split("@")[0]
        if cmd == "/on":
            notifications_on = True
            send("🟢 Alerts ON")
        elif cmd == "/off":
            notifications_on = False
            send("🔴 Alerts OFF")
        elif cmd == "/price":
            cmd_price()
        elif cmd == "/history":
            send(history_text(), menu_kb())
        elif cmd in ("/start", "/menu"):
            send(dashboard_text(), menu_kb())
        elif cmd == "/status":
            send(status_text(), menu_kb())
    return offset


_scan_alive = {"t": time.time(), "saved": 0.0}


def scanner(last):
    """Continuous fast block scan; runs beside the Telegram loop so alerts
    are independent of button traffic."""
    global scanned_head, last_block
    while True:
        try:
            latest = block_number()
            if latest and latest > last:
                scan(last + 1, latest)
                last = latest
                scanned_head = latest
                last_block = latest
            _scan_alive["t"] = time.time()
            if _scan_alive["t"] - _scan_alive["saved"] > 60:
                save_state()          # keep resume point fresh for crashes
                _scan_alive["saved"] = _scan_alive["t"]
        except Exception as e:
            print(f"scan error: {e}")
        fresh_stats()                 # keep cache warm for instant alerts
        time.sleep(SCAN_INTERVAL)


# --------------------------------------------------------------------- main

def _single_instance():
    """Hold a local socket; a second bot instance exits instead of
    double-alerting."""
    import socket
    s = socket.socket()
    try:
        s.bind(("127.0.0.1", 49037))
        return s
    except OSError:
        sys.exit("another instance is already running")


def main():
    global last_block, scanned_head
    _INSTANCE = _single_instance()
    if not BOT_TOKEN:
        sys.exit("Set BOT_TOKEN in .env (see .env.example)")
    if not CHAT_ID:
        print("no CHAT_ID yet - send /start to your bot to link it")

    load_state()
    last = block_number()
    if last is None:
        sys.exit("Could not reach any BSC RPC endpoint")

    fresh_stats(force=True)
    if not index_done:
        scanned_head = last              # blocks above this are live-scanned
        send("⏳ Indexing liquidity history in background (free archive RPC, "
             "may take a while — progress in tracker.log).")
        print("indexing liquidity history in background...")
        threading.Thread(target=backfill, daemon=True).start()
    if scanned_head and scanned_head < last:
        print(f"filling gap {scanned_head + 1}..{last}")
        fill_gap(last)

    last_block = last
    print(f"tracking {SYM} pools from block {last}")
    send(dashboard_text(), menu_kb())

    threading.Thread(target=scanner, args=(last,), daemon=True).start()

    offset = 0
    while True:
        try:
            offset = poll_updates(offset)   # wakes instantly on button/command
        except Exception as e:
            print(f"tg loop error: {e}")
            time.sleep(3)
        # watchdog: relaunch the scanner if it ever stalls or dies
        if time.time() - _scan_alive["t"] > 120:
            print("watchdog: scanner stalled, restarting it")
            _scan_alive["t"] = time.time()
            threading.Thread(target=scanner, args=(scanned_head or 0,),
                             daemon=True).start()


if __name__ == "__main__":
    main()
