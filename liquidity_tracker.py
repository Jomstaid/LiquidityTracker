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
POLL_INTERVAL = int(os.environ.get("POLL_INTERVAL", "8"))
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

notifications_on = True
last_block = 0
start_time = time.time()

STATE_FILE = "state.json"
last_event = None          # last liquidity event seen, persisted to state.json


def load_state():
    global last_event
    try:
        import json
        last_event = json.load(open(STATE_FILE, encoding="utf-8")).get("last_event")
    except Exception:
        last_event = None


def save_state():
    try:
        import json
        json.dump({"last_event": last_event}, open(STATE_FILE, "w"))
    except Exception:
        pass

# ------------------------------------------------------------------ helpers

def rpc(method, params):
    """Call a JSON-RPC method, falling back across public BSC endpoints."""
    for url in RPCS:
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


def scan_logs(from_block, to_block):
    """One getLogs call for both pools (V3 Mint/Burn + V4 ModifyLiquidity)."""
    if to_block - from_block > 50:      # 1rpc caps getLogs at 50 blocks
        from_block = to_block - 50
    return rpc("eth_getLogs", [{
        "address": [V3_POOL, V4_MANAGER],
        "topics": [[TOPIC_V3_MINT, TOPIC_V3_BURN, TOPIC_V4_MODIFY]],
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


# --------------------------------------------------------------- telegram

def send(text, kb=None):
    if not CHAT_ID:
        return
    body = {
        "chat_id": CHAT_ID,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if kb:
        body["reply_markup"] = kb
    try:
        requests.post(f"{TG_API}/sendMessage", json=body, timeout=10)
    except Exception as e:
        print(f"telegram send failed: {e}")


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
         {"text": "🧪 Test alert", "callback_data": "test"}],
        [{"text": "🔍 EMYA on BscScan",
          "url": f"https://bscscan.com/token/{TOKEN}"}],
    ]}


def dashboard_text():
    """Single all-in-one panel: status + both pool prices."""
    stats = get_pool_stats()
    up = int(time.time() - start_time)
    h, m = up // 3600, (up % 3600) // 60
    parts = [
        "⚙️ <b>EMYA LIQUIDITY TRACKER</b>\n",
        f"Alerts: 🟢 ALWAYS ON   ·   Scanning every {POLL_INTERVAL}s",
        f"Last block: {last_block:,}   ·   Uptime: {h}h {m}m\n",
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
    if last_event:
        icon = "🟢" if last_event["added"] else "🔴"
        act = "ADDED" if last_event["added"] else "REMOVED"
        if last_event.get("test"):
            act += " · TEST"
        when = time.strftime("%d %b %Y · %H:%M", time.localtime(last_event["ts"]))
        parts.append(
            f"🕐 <b>Last liquidity tx</b>\n"
            f"├ {icon} {act} ≈ {fmt_usd(last_event['usd'])}\n"
            f"├ {when}\n"
            f"└ <a href=\"https://bscscan.com/tx/{last_event['tx']}\">view tx</a>"
        )
    else:
        parts.append("🕐 <b>Last liquidity tx</b>\n└ none detected yet")
    return "\n".join(parts)


def status_text():
    up = int(time.time() - start_time)
    h, m = up // 3600, (up % 3600) // 60
    return (
        "📊 <b>STATUS</b>\n\n"
        f"Alerts: {'🟢 ON' if notifications_on else '🔴 OFF'}\n"
        f"Last block scanned: {last_block:,}\n"
        f"Uptime: {h}h {m}m\n"
        f"Min alert: {fmt_usd(MIN_ALERT_USD)}"
    )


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

def alert(added, pool_name, pool_key, stats, usd, emya_amt, usdt_amt, tx, test=False):
    a = stats.get(pool_key, {})
    price = a.get("token_price_usd", "?")
    fdv = float(a.get("fdv_usd") or 0)
    reserve = float(a.get("reserve_in_usd") or 0)
    icon, action = ("🟢", "LIQUIDITY ADDED") if added else ("🔴", "LIQUIDITY REMOVED")
    if test:
        action += " · TEST"
    send(
        f"{icon} <b>{action}</b> · {pool_name}\n\n"
        f"<b>≈ {fmt_usd(usd)}</b>\n"
        f"├ {fmt_num(emya_amt)} EMYA\n"
        f"└ {fmt_num(usdt_amt)} USDT\n\n"
        f"Price: <b>${price}</b>\n"
        f"FDV: {fmt_usd(fdv)}  ·  Pool TVL: {fmt_usd(reserve)}\n\n"
        f"<a href=\"https://bscscan.com/tx/{tx}\">View transaction</a>",
        kb={"inline_keyboard": [[
            {"text": "🔍 View on BscScan", "url": f"https://bscscan.com/tx/{tx}"},
        ]]},
    )


def scan(from_block, to_block):
    global last_block
    stats = None  # lazy: only hit GeckoTerminal when an event fires

    for log in scan_logs(from_block, to_block):
        addr = log["address"].lower()
        d = log["data"]
        tx = log["transactionHash"]

        if addr == V3_POOL.lower():
            if stats is None:
                stats = get_pool_stats()
            added = log["topics"][0].lower() == TOPIC_V3_MINT
            usdt_amt = word(d, 1) / 10 ** DEC_USDT      # token0 = USDT
            emya_amt = word(d, 2) / 10 ** DEC_EMYA      # token1 = EMYA
            a = stats.get(V3_POOL.lower(), {})
            emya_usd = float(a.get("token_price_usd") or 0)
            usdt_usd = float(a.get("quote_token_price_usd") or 1)
            usd = usdt_amt * usdt_usd + emya_amt * emya_usd
            name, key = "EMYA/USDT (PancakeSwap V3)", V3_POOL.lower()

        elif addr == V4_MANAGER.lower() and \
                log["topics"][1].lower() == V4_POOL_ID.lower():
            if stats is None:
                stats = get_pool_stats()
            tick_lo, tick_hi, liq_delta = word(d, 0), word(d, 1), word(d, 2)
            added = liq_delta > 0
            a = stats.get(V4_POOL_ID.lower(), {})
            emya_usd = float(a.get("token_price_usd") or 0)
            usdt_usd = float(a.get("quote_token_price_usd") or 1)
            t_now = current_tick(float(a.get("base_token_price_quote_token") or 0))
            amt0, amt1 = v4_amounts(liq_delta, tick_lo, tick_hi, t_now)
            usdt_amt = amt0 / 10 ** DEC_USDT            # currency0 = USDT
            emya_amt = amt1 / 10 ** DEC_EMYA            # currency1 = EMYA
            usd = usdt_amt * usdt_usd + emya_amt * emya_usd
            name, key = "EMYA/USDT (Uniswap V4)", V4_POOL_ID.lower()

        else:
            continue

        global last_event
        last_event = {"added": added, "usd": usd, "tx": tx,
                      "ts": int(time.time()), "pool": name}
        save_state()
        print(f"{'ADD' if added else 'REMOVE'} {name}: {fmt_usd(usd)} tx={tx}")
        if notifications_on and usd >= MIN_ALERT_USD:
            alert(added, name, key, stats, usd, emya_amt, usdt_amt, tx)

    last_block = to_block


# --------------------------------------------------------------- commands & buttons

def cmd_price():
    stats = get_pool_stats()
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
    send("💲 <b>EMYA PRICE</b>\n\n" + "\n\n".join(parts))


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
    """Long-poll: waits up to POLL_INTERVAL, returns instantly on input."""
    global notifications_on, CHAT_ID
    try:
        r = requests.get(f"{TG_API}/getUpdates",
                         params={"offset": offset, "timeout": POLL_INTERVAL},
                         timeout=POLL_INTERVAL + 10)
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
            elif data == "test":
                global last_event
                last_event = {"added": True, "usd": 12450.0,
                              "tx": "0x" + "0" * 64, "ts": int(time.time()),
                              "pool": "EMYA/USDT (PancakeSwap V3)", "test": True}
                save_state()
                alert(True, "EMYA/USDT (PancakeSwap V3)", V3_POOL.lower(),
                      get_pool_stats(), 12450.0, 340_000.0, 6230.0,
                      last_event["tx"], test=True)
            elif data == "price":
                cmd_price()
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
        elif cmd in ("/start", "/menu"):
            send(dashboard_text(), menu_kb())
        elif cmd == "/status":
            send(status_text(), menu_kb())
    return offset


# --------------------------------------------------------------------- main

def main():
    if not BOT_TOKEN:
        sys.exit("Set BOT_TOKEN in .env (see .env.example)")
    if not CHAT_ID:
        print("no CHAT_ID yet - send /start to your bot to link it")

    load_state()
    last = block_number()
    if last is None:
        sys.exit("Could not reach any BSC RPC endpoint")
    print(f"tracking EMYA pools from block {last}")
    send(dashboard_text(), menu_kb())

    offset = 0
    while True:
        offset = poll_updates(offset)   # paces the loop; wakes instantly on input
        latest = block_number()
        if latest and latest > last:
            scan(last + 1, latest)
            last = latest


if __name__ == "__main__":
    main()
