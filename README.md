# Token Liquidity Tracker

Telegram bot that watches the on-chain liquidity pools of
[Token](https://bscscan.com/token/0xEF7249d409952CAa610364f886F3850cb8E801e4)
`0xEF7249d409952CAa610364f886F3850cb8E801e4` (BSC) and alerts you the moment
liquidity is **added** or **removed**.

## What each alert shows

- USD value of liquidity added/removed (exact amounts decoded from the event)
- Token amounts (token + USDT)
- Current token price
- FDV / market cap
- Total pool liquidity
- BscScan link to the transaction

## Tracked pools

| Pool | Address | Events |
|------|---------|--------|
| PancakeSwap V3 TOKEN/USDT 1% | `0x3c38f5ca45b34620cee7bcdf0fd457ff51240f6b` | `Mint` / `Burn` |
| Uniswap V4 TOKEN/USDT 87% | poolId `0x112836...f1a3c` | `ModifyLiquidity` on PoolManager `0x28e2Ea090877bF75740558f6BFB36A5ffeE9e9dF` |

## Setup

```bat
pip install -r requirements.txt
copy .env.example .env
```

Edit `.env`, paste your `BOT_TOKEN` (from [@BotFather](https://t.me/BotFather)).
`CHAT_ID` can stay empty — it auto-fills.

```bat
python liquidity_tracker.py
```

Then open Telegram and send `/start` to your bot. It replies "Tracker linked"
and saves your chat id to `.env`.

## Run 24/7 (Windows)

`run_bot.bat` restarts the bot automatically if it crashes and logs to
`tracker.log`. To start it every time you log into Windows:

```bat
schtasks /create /tn "TokenLiquidityTracker" /sc onlogon /tr "cmd /c start /min \"\" \"C:\path\to\run_bot.bat\"" /f
schtasks /run /tn TokenLiquidityTracker   :: start it now
schtasks /delete /tn TokenLiquidityTracker /f   :: uninstall
```

Note: it starts on Windows **login**. For true always-on (no login), run it
on a VPS instead.

## Bot UI

Alerts are **always on**. The `/start` or `/menu` dashboard shows everything
in one message (status + both pool prices) with buttons:

- **🔄 Refresh** — update the dashboard in place
- **📜 History** — last 10 liquidity add/remove events with dates + tx links
- **🧪 Test alert** — send a demo liquidity alert (not saved to history)
- **🔍 Token on BscScan** — token page

Commands also work: `/price` `/status` `/on` `/off`.

## Config (`.env`)

| Key | Default | Description |
|-----|---------|-------------|
| `BOT_TOKEN` | — | required, from @BotFather |
| `CHAT_ID` | auto | your chat id (auto-linked on first `/start`) |
| `POLL_INTERVAL` | `8` | seconds between block scans |
| `MIN_ALERT_USD` | `0` | ignore events smaller than this USD value |
| `BSCSCAN_API_KEY` | — | optional: speeds up first-run history indexing (free keyless RPC walk takes ~30 min in background) |

## How it works

Every `POLL_INTERVAL` seconds the bot scans newly mined BSC blocks via a free
public RPC (`publicnode`, fallback `1rpc`) for the pools' liquidity events.
Because detection is event-based, swaps/buys can never trigger a false alert.
USD pricing, FDV and pool reserves come from the GeckoTerminal API (free,
no key).

## Files

| File | Purpose |
|------|---------|
| `liquidity_tracker.py` | the bot (single file) |
| `run_bot.bat` | crash-restart wrapper + `tracker.log` output |
| `.env` | your secrets — **gitignored, never commit it** |
| `.env.example` | config template |
