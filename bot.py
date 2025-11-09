import asyncio
import websockets
import json
import aiohttp
from telegram import Bot
from telegram.constants import ParseMode
import os
import time
import logging
from aiohttp import ClientError

# === CONFIG ===
BOT_TOKEN = os.getenv("BOT_TOKEN")
CHAT_ID = int(os.getenv("CHAT_ID", "0"))
MORALIS_API_KEY = os.getenv("MORALIS_API_KEY")

MIN_MARKET_CAP = 15000
DEDUP_FILE = "processed_tokens.json"
DEDUP_EXPIRY = 3600  # 1 hour

# === Logging Setup ===
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("bot.log", encoding="utf-8"),
        logging.StreamHandler()
    ]
)

# === Telegram Bot ===
if not BOT_TOKEN or CHAT_ID == 0:
    logging.critical("Missing BOT_TOKEN or CHAT_ID environment variable.")
    raise SystemExit("Please set BOT_TOKEN and CHAT_ID before running the bot.")

bot = Bot(token=BOT_TOKEN)

# === Deduplication cache ===
processed_tokens = {}


# === Load processed tokens ===
def load_processed_tokens():
    global processed_tokens
    if os.path.exists(DEDUP_FILE):
        try:
            with open(DEDUP_FILE, "r") as f:
                processed_tokens = json.load(f)
                processed_tokens = {k: float(v) for k, v in processed_tokens.items()}
            logging.info(f"✅ Loaded {len(processed_tokens)} processed tokens from file.")
        except Exception as e:
            logging.error(f"❌ Failed to load dedup file: {e}")


# === Save processed tokens ===
def save_processed_tokens():
    try:
        with open(DEDUP_FILE, "w") as f:
            json.dump(processed_tokens, f)
        logging.info(f"💾 Saved {len(processed_tokens)} processed tokens.")
    except Exception as e:
        logging.error(f"❌ Failed to save dedup file: {e}")


# === Async HTTP Helper with Retry ===
async def fetch_json(session, url, headers=None, retries=3, timeout=10):
    for attempt in range(1, retries + 1):
        try:
            async with session.get(url, headers=headers, timeout=timeout) as response:
                if response.status == 200:
                    return await response.json()
                else:
                    logging.warning(f"⚠️ Non-200 response {response.status} from {url}")
        except asyncio.TimeoutError:
            logging.warning(f"⏳ Timeout on {url} (attempt {attempt}/{retries})")
        except ClientError as e:
            logging.warning(f"HTTP error {e} (attempt {attempt}/{retries})")
        except Exception as e:
            logging.error(f"Unexpected HTTP error on {url}: {e}")

        await asyncio.sleep(2 * attempt)  # exponential backoff
    return {}


# === Handle each new token ===
async def handle_new_token(token, session):
    try:
        mint = token.get("mint")
        symbol = token.get("symbol", "")
        current_time = time.time()

        # Cleanup expired tokens
        expired = [m for m, t in processed_tokens.items() if current_time - t > DEDUP_EXPIRY]
        for m in expired:
            processed_tokens.pop(m, None)

        if mint in processed_tokens:
            logging.info(f"⏩ Skipped {symbol} — already processed.")
            return

        name = token.get("name", "Unknown")
        link = f"https://pump.fun/coin/{mint}"

        # === Fetch token details ===
        pump_url = f"https://frontend-api.pump.fun/coins/{mint}"
        extra = await fetch_json(session, pump_url)
        if not extra:
            logging.warning(f"⚠️ No data for token {mint}")
            return

        pooled_sol = round(extra.get("virtual_sol_reserves", 0), 2)
        burned_percent = round(extra.get("burned", 0) * 100, 2) if extra.get("burned") else 0
        renounced = extra.get("mint_authority")
        freeze_revoked = extra.get("freeze_authority")

        # === Fetch price and market cap ===
        headers = {"X-API-Key": MORALIS_API_KEY}
        price_url = f"https://deep-index.moralis.io/api/v2.2/solana/token/{mint}/price"
        meta = await fetch_json(session, price_url, headers=headers)

        price = meta.get("usdPrice", 0)
        mcap = meta.get("marketCapUsd", 0)

        # === Filter ===
        if not (mcap >= MIN_MARKET_CAP and burned_percent == 100 and renounced is None and freeze_revoked is None):
            logging.info(f"🚫 Skipped {symbol} — conditions not met.")
            return

        # Save processed token
        processed_tokens[mint] = current_time
        save_processed_tokens()

        # === Build Telegram Message ===
        message = f"""
🚀 <b>ALPHA CALL DETECTED!</b>

💎 <b>{name}</b> (<code>${symbol}</code>)
📜 <b>CA:</b> <code>{mint}</code>

💰 <b>Price:</b> ${price:.8f}
📈 <b>Market Cap:</b> ${round(mcap, 2) if mcap else 'N/A'}
🪙 <b>Pooled SOL:</b> {pooled_sol} ◎

🔥 <b>Burn:</b> {burned_percent}%
🧍‍♂️ <b>Renounced:</b> {renounced if renounced else 'None'}
🧊 <b>Freeze Revoked:</b> {freeze_revoked if freeze_revoked else 'None'}

🔗 <a href="{link}">View on Pump.fun</a>
⚠️ <i>Alpha signal — DYOR</i>
        """

        # Send Telegram message (in thread)
        try:
            await asyncio.to_thread(
                bot.send_message,
                chat_id=CHAT_ID,
                text=message,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True
            )
            logging.info(f"✅ Sent Alpha Call for ${symbol}")
        except Exception as e:
            logging.error(f"❌ Failed to send Telegram message for {symbol}: {e}")

    except Exception as e:
        logging.exception(f"❌ Error handling token: {e}")


# === Listen to new tokens ===
async def listen_new_tokens():
    uri = "wss://pumpportal.fun/api/data"
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                async with websockets.connect(uri, ping_interval=20, ping_timeout=30) as websocket:
                    await websocket.send(json.dumps({"method": "subscribeNewToken"}))
                    logging.info("✅ Subscribed to Pump.fun new token stream...")

                    while True:
                        try:
                            message = await websocket.recv()
                            data = json.loads(message)
                            if data.get("event") == "newToken":
                                token = data.get("data", {})
                                asyncio.create_task(handle_new_token(token, session))
                        except websockets.ConnectionClosed:
                            logging.warning("⚠️ WebSocket disconnected, reconnecting...")
                            break
                        except json.JSONDecodeError:
                            logging.warning("⚠️ Received invalid JSON message.")
                        except Exception as e:
                            logging.exception(f"Error receiving message: {e}")

            except Exception as e:
                logging.error(f"⚠️ Connection error: {e}, retrying in 5s...")
                await asyncio.sleep(5)


# === MAIN ===
if __name__ == "__main__":
    load_processed_tokens()
    try:
        asyncio.run(listen_new_tokens())
    except KeyboardInterrupt:
        logging.info("🛑 Bot stopped by user.")
    except Exception as e:
        logging.exception(f"💥 Fatal error: {e}")