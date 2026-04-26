import asyncio
import json
import websockets
import os
from dotenv import load_dotenv
from eth_account import Account

from hyperliquid.exchange import Exchange
from hyperliquid.info import Info

# ==============================
# CONFIG
# ==============================
load_dotenv()

API_URL = "https://api.hyperliquid.xyz"
WS_URL = "wss://api.hyperliquid.xyz/ws"

PRIVATE_KEY = os.getenv("PRIVATE_KEY")

SYMBOL = "BTC"
SIZE = 0.00014
LEVERAGE = 40

# ==============================
# INIT
# ==============================
account = Account.from_key(PRIVATE_KEY)

exchange = Exchange(account, API_URL)
info = Info(API_URL)

# Set isolated leverage
exchange.update_leverage(
    LEVERAGE,   # first argument
    SYMBOL,     # second argument
    False       # isolated (is_cross=False)
)

print("[✓] Leverage set")

# Shared state
orderbook = {
    "bid": None,
    "ask": None
}

position_open = False

# ==============================
# STRATEGY ENGINE
# ==============================
async def strategy():
    global position_open

    while True:
        if orderbook["bid"] and orderbook["ask"]:
            bid = orderbook["bid"]
            ask = orderbook["ask"]

            spread = ask - bid
            mid = (ask + bid) / 2

            # Example strategy (replace this!)
            if spread > 1 and not position_open:
                print(f"[TRADE] Spread={spread:.2f} → BUY")

                try:
                    exchange.market_open(
                        SYMBOL,
                        True,   # BUY
                        SIZE
                    )
                    position_open = True

                except Exception as e:
                    print("[ERROR]", e)

        await asyncio.sleep(0)  # non-blocking

# ==============================
# WEBSOCKET HANDLER
# ==============================
async def ws_handler():
    global orderbook

    async with websockets.connect(WS_URL) as ws:
        sub_msg = {
            "method": "subscribe",
            "subscription": {
                "type": "l2Book",
                "coin": SYMBOL
            }
        }

        await ws.send(json.dumps(sub_msg))
        print("[✓] Subscribed to orderbook")

        while True:
            try:
                msg = await ws.recv()
                data = json.loads(msg)

                # ✅ Ensure correct structure
                if (
                    "channel" in data and
                    data["channel"] == "l2Book" and
                    "data" in data and
                    "levels" in data["data"]
                ):
                    levels = data["data"]["levels"]

                    best_bid = float(levels[0][0]["px"])
                    best_ask = float(levels[1][0]["px"])

                    orderbook["bid"] = best_bid
                    orderbook["ask"] = best_ask

            except Exception as e:
                print("[WS ERROR]", e)

# ==============================
# MAIN
# ==============================
async def main():
    await asyncio.gather(
        ws_handler(),
        strategy()
    )

if __name__ == "__main__":
    asyncio.run(main())