#!/usr/bin/env python3
"""
EMYA liquidity tracker.

Watches the token's liquidity pools on BSC for on-chain liquidity
add/remove events and sends a Telegram alert with the USD amount,
current token price and market cap (FDV).

Tracked pools:
  - PancakeSwap V3  EMYA/USDT 1%   (Mint / Burn events on the pool contract)
  - Uniswap V4      EMYA/USDT 87%  (ModifyLiquidity events on the PoolManager)

Price / FDV / pool reserves come from the GeckoTerminal API.

Setup: see README.md. Config is read from .env next to this file.
"""

import os
import sys
import time
import math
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
POLL_INTERVAL = int(os.environ.get("POLL_INTERVAL", "12"))
MIN_ALERT_USD = float(os.environ.get("MIN_ALERT_USD", "0"))

TG_API = f"https://api.telegram.org/bot{BOT_TOKEN}"

# ------------------------------------------------------------------ chain data

TOKEN = "0xEF7249d409952CAa610364f886F3850cb8E801e4"   # EMYA
USDT = "0x55d398326f99059ff775485246999027b3197955"
DEC_EMYA, DEC_USDT = 18, 18

V3_POOL = "0x3c38f5ca45b34620cee7bcdf0fd457ff51240f6b"       # PancakeSwap V3
V4_POOL_ID = "0x112836cabf9f6a6121aeaf3e4a08536ee8c542bd4f346924dc5521f6126f1a3c"
V4_MANAGER = "0x28e2Ea090877bF75740558f6BFB36A5ffeE9e9dF"    # Uniswap V4 PoolManager

# event topic hashes (keccak256 of the event signature)
TOPIC_V3_MINT = "0x7a53080ba414158be7ec69b987b5fb7d07dee101fe85488f0853ae16239d0bde"
TOPIC_V3_BURN = "0x0c396cd989a39f4459b5fa1aed6a9a8dcdbc45908acfd67e028cd568da98982c"
TOPIC_V4_MODIFY = "0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec"

GT_POOLS_URL = f"https://api.geckoterminal.com/api/v2/networks/bsc/tokens/{TOKEN}/pools"

RPCS = [
    "https://bsc-rpc.publicnode.com",
    "https://1rpc.io/bnb",
]

# ------------------------------------------------------------------ helpers

def rpc(method, params):
    """Call a JSON-RPC method, falling back across public BSC endpoints."""
    for url in RPCS:
        try:
            r = requests.post(url, json={
                "jsonrpc": "2.0", "id": 1, "method": method, "params": params,
            }, timeout=15)
            out = r.json()
            if "result" in out:
                return out["result"]
        except Exception:
            continue
    return None


def block_number():
    r = rpc("eth_blockNumber", [])
    return int(r, 16) if r else None


def get_logs(address, topics, from_block, to_block):
    # keep catch-up ranges sane (1rpc caps getLogs at 50 blocks)
    if to_block - from_block > 50:
        from_block = to_block - 50
    return rpc("eth_getLogs", [{
        "address": address,
        "topics": topics,
        "fromBlock": hex(from_block),
        "toBlock": hex(to_block),
    }]) or []


def word(hex_data, i):
    """Return 32-byte word i of ABI-encoded log data as a signed int."""
    v = int(hex_data[2 + i * 64: 2 + (i + 1) * 64], 16)
    return v - (1 << 256) if v >= (1 << 255) else v


def get_pool_stats():
    """GeckoTerminal: {pool_address_lower: attributes} for the token's pools."""
    try:
        r = requests.get(GT_POOLS_URL, timeout=15)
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


def send(text):
    if not CHAT_ID:
        return
    try:
        requests.post(f"{TG_API}/sendMessage", json={
            "chat_id": CHAT_ID,
            "text": text,
            "disable_web_page_preview": True,
        }, timeout=15)
    except Exception as e:
        print(f"telegram send failed: {e}")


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
    """Pool tick from the human price of currency1 (EMYA) in currency0 (USDT)."""
    if not price_quote_per_base or price_quote_per_base <= 0:
        return 0
    raw = price_quote_per_base * 10 ** (DEC_EMYA - DEC_USDT)
    return math.log(raw) / math.log(1.0001)


# ------------------------------------------------------------------ alerts

notifications_on = True


def pool_line(stats, pool_key, label):
    a = stats.get(pool_key)
    if not a:
        return f"{label}: stats unavailable"
    return (f"{label}\n"
            f"  price {a['token_price_usd']} USD | liquidity {fmt_usd(float(a['reserve_in_usd']))}\n"
            f"  FDV {fmt_usd(float(a['fdv_usd']))}")


def alert(action, pool_name, pool_key, stats, usd, emya_amt, usdt_amt, tx):
    a = stats.get(pool_key, {})
    price = a.get("token_price_usd", "?")
    fdv = float(a.get("fdv_usd") or 0)
    reserve = float(a.get("reserve_in_usd") or 0)
    icon = "\U0001F7E2" if action == "ADDED" else "\U0001F534"
    send(
        f"{icon} LIQUIDITY {action}\n"
        f"Pool: {pool_name}\n"
        f"Amount: ~{fmt_usd(usd)}\n"
        f"  {fmt_num(emya_amt)} EMYA + {fmt_num(usdt_amt)} USDT\n"
        f"\n"
        f"Price: ${price}\n"
        f"FDV/mcap: {fmt_usd(fdv)}\n"
        f"Pool liquidity: {fmt_usd(reserve)}\n"
        f"https://bscscan.com/tx/{tx}"
    )


def scan(from_block, to_block):
    stats = None  # lazy: only hit GeckoTerminal when an event fires

    for log in get_logs(V3_POOL, [[TOPIC_V3_MINT, TOPIC_V3_BURN]], from_block, to_block):
        if stats is None:
            stats = get_pool_stats()
        added = log["topics"][0].lower() == TOPIC_V3_MINT
        d = log["data"]
        usdt_amt = word(d, 1) / 10 ** DEC_USDT          # token0 = USDT
        emya_amt = word(d, 2) / 10 ** DEC_EMYA          # token1 = EMYA
        a = stats.get(V3_POOL.lower(), {})
        emya_usd = float(a.get("token_price_usd") or 0)
        usdt_usd = float(a.get("quote_token_price_usd") or 1)
        usd = usdt_amt * usdt_usd + emya_amt * emya_usd
        print(f"V3 {'MINT' if added else 'BURN'}: {fmt_usd(usd)} tx={log['transactionHash']}")
        if notifications_on and usd >= MIN_ALERT_USD:
            alert("ADDED" if added else "REMOVED", "EMYA/USDT (PancakeSwap V3)",
                  V3_POOL.lower(), stats, usd, emya_amt, usdt_amt,
                  log["transactionHash"])

    logs = get_logs(V4_MANAGER, [TOPIC_V4_MODIFY, V4_POOL_ID], from_block, to_block)
    for log in logs:
        if stats is None:
            stats = get_pool_stats()
        d = log["data"]
        tick_lo, tick_hi, liq_delta = word(d, 0), word(d, 1), word(d, 2)
        added = liq_delta > 0
        a = stats.get(V4_POOL_ID.lower(), {})
        emya_usd = float(a.get("token_price_usd") or 0)
        usdt_usd = float(a.get("quote_token_price_usd") or 1)
        price_q = float(a.get("base_token_price_quote_token") or 0)
        t_now = current_tick(price_q)
        amt0, amt1 = v4_amounts(liq_delta, tick_lo, tick_hi, t_now)
        usdt_amt = amt0 / 10 ** DEC_USDT                # currency0 = USDT
        emya_amt = amt1 / 10 ** DEC_EMYA                # currency1 = EMYA
        usd = usdt_amt * usdt_usd + emya_amt * emya_usd
        print(f"V4 {'ADD' if added else 'REMOVE'}: {fmt_usd(usd)} tx={log['transactionHash']}")
        if notifications_on and usd >= MIN_ALERT_USD:
            alert("ADDED" if added else "REMOVED", "EMYA/USDT (Uniswap V4)",
                  V4_POOL_ID.lower(), stats, usd, emya_amt, usdt_amt,
                  log["transactionHash"])


# --------------------------------------------------------------- telegram cmds

HELP = (
    "EMYA liquidity tracker\n"
    "/on - enable alerts\n"
    "/off - disable alerts\n"
    "/price - current price / FDV / pool liquidity\n"
    "/status - tracker status"
)


def cmd_price():
    stats = get_pool_stats()
    if not stats:
        send("GeckoTerminal unavailable right now.")
        return
    send(pool_line(stats, V3_POOL.lower(), "EMYA/USDT (PancakeSwap V3)") + "\n\n"
         + pool_line(stats, V4_POOL_ID.lower(), "EMYA/USDT (Uniswap V4)"))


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
    global notifications_on, CHAT_ID
    try:
        r = requests.get(f"{TG_API}/getUpdates",
                         params={"offset": offset, "timeout": 0}, timeout=15)
        for u in r.json().get("result", []):
            offset = u["update_id"] + 1
            msg = u.get("message") or {}
            chat = str(msg.get("chat", {}).get("id") or "")
            if not CHAT_ID and chat:
                CHAT_ID = chat
                _save_chat_id(chat)
                print(f"linked chat id {chat}")
                send("Tracker linked to this chat. Alerts ON.\n" + HELP)
                continue
            if chat != str(CHAT_ID):
                continue
            cmd = (msg.get("text") or "").strip().lower().split("@")[0]
            if cmd == "/on":
                notifications_on = True
                send("Alerts ON")
            elif cmd == "/off":
                notifications_on = False
                send("Alerts OFF")
            elif cmd == "/price":
                cmd_price()
            elif cmd in ("/start", "/status"):
                send(HELP + f"\n\nAlerts: {'ON' if notifications_on else 'OFF'}")
    except Exception:
        pass
    return offset


# --------------------------------------------------------------------- main

def main():
    if not BOT_TOKEN:
        sys.exit("Set BOT_TOKEN in .env (see .env.example)")
    if not CHAT_ID:
        print("no CHAT_ID yet - send /start to your bot to link it")

    last = block_number()
    if last is None:
        sys.exit("Could not reach any BSC RPC endpoint")
    print(f"tracking EMYA pools from block {last}")
    send(f"EMYA liquidity tracker started. Alerts ON.\n{HELP}")

    offset = 0
    while True:
        offset = poll_updates(offset)
        latest = block_number()
        if latest and latest > last:
            scan(last + 1, latest)
            last = latest
        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
