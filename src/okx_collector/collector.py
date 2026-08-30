import asyncio
import json
import logging
import aiosqlite
import websockets
from pydantic import ValidationError

from .models import OKXCandle
from .db import DB_FILE, DatabaseManager, SourceRank, DataIntegrityError

OKX_WS_URL = "wss://ws.okx.com:8443/ws/v5/business"
INST_ID = "BTC-USDT-SWAP"

# App-level heartbeat (OKX documented behavior). OKX expects activity; a safe
# interval BELOW 30s triggers a client 'ping', and a missing 'pong' within the
# allowed window marks the connection unhealthy -> existing reconnect path.
HEARTBEAT_INTERVAL_S = 25.0   # no inbound message for this long -> send "ping"
PONG_TIMEOUT_S = 10.0         # wait for "pong" this long before reconnecting

class CollectorEngine:
    def __init__(self, queue: asyncio.Queue, db_manager: DatabaseManager):
        self.queue = queue
        self.db_manager = db_manager

    async def insert_candle(self, db: aiosqlite.Connection, candle: OKXCandle):
        try:
            if candle.confirm == 1:
                # 5. Event Queue Isolation: collector writes confirmed candle to DB first
                await self.db_manager.insert_canonical(db, candle, "WS_CANDLE_CLOSED", SourceRank.WS_CANDLE_CLOSED)
                await db.commit()
                
                # then pushes to asyncio.Queue
                try:
                    # use non-blocking queue put
                    self.queue.put_nowait(candle)
                    logging.info(f"Published confirmed candle to Event Bus: ts={candle.ts}")
                except asyncio.QueueFull:
                    # if queue is full, log audit warning and keep collector alive
                    logging.warning(f"AUDIT WARNING: Event bus queue is full! Dropping candle ts={candle.ts} for bot.")
            else:
                await self.db_manager.insert_live(db, candle, "WS_LIVE")
                await db.commit()

        except DataIntegrityError as die:
            logging.error(f"Data Integrity Error: {die}")
        except Exception as e:
            logging.error(f"Error inserting candle to DB: {e}")

    async def process_message(self, message: str, db: aiosqlite.Connection):
        try:
            data = json.loads(message)
            if "data" in data and isinstance(data["data"], list):
                inst_id = data.get("arg", {}).get("instId", INST_ID)
                for item in data["data"]:
                    try:
                        if isinstance(item, list) and len(item) == 9:
                            item_dict = {
                                "inst_id": inst_id,
                                "bar": "1m",
                                "ts": int(item[0]),
                                "open": float(item[1]),
                                "high": float(item[2]),
                                "low": float(item[3]),
                                "close": float(item[4]),
                                "volume": float(item[5]),
                                "vol_ccy": float(item[6]),
                                "vol_ccy_quote": float(item[7]),
                                "confirm": int(item[8])
                            }
                            candle = OKXCandle.model_validate(item_dict)
                            await self.insert_candle(db, candle)
                        else:
                            logging.error(f"Invalid candle data format: {item}")
                            
                    except ValidationError as ve:
                        logging.error(f"Validation Error for candle: {ve}")
                    except Exception as e:
                        logging.error(f"Error parsing candle item: {e}")

        except json.JSONDecodeError:
            pass # Ping/Pong or other non-json
        except Exception as e:
            logging.error(f"Error processing WS message: {e}")

    async def _receive_loop(self, ws, db):
        """Receive loop with OKX app-level heartbeat.

        - any inbound message (market data, server 'ping') resets the inactivity timer
        - if nothing arrives within HEARTBEAT_INTERVAL_S, send string 'ping'
        - expect string 'pong' within PONG_TIMEOUT_S; a missing pong raises
          ConnectionError so run() exercises the existing reconnect path
        - a server 'ping' is answered with 'pong' (documented OKX behavior)
        Raises ConnectionError / websockets.ConnectionClosed on failure.
        """
        while True:
            try:
                message = await asyncio.wait_for(ws.recv(), timeout=HEARTBEAT_INTERVAL_S)
            except asyncio.TimeoutError:
                # Inactivity: send client ping, expect pong
                await ws.send("ping")
                logging.info("Heartbeat: inactivity -> sent ping")
                try:
                    message = await asyncio.wait_for(ws.recv(), timeout=PONG_TIMEOUT_S)
                except asyncio.TimeoutError:
                    raise ConnectionError("Heartbeat: pong not received within timeout") from None
                if message == "pong":
                    logging.info("Heartbeat: pong received, connection healthy")
                    continue
                # Non-pong during pong window = market data activity; process it.

            if message == "ping":
                # Server heartbeat -> answer pong
                await ws.send("pong")
                logging.info("Heartbeat: answered server ping with pong")
                continue
            if message == "pong":
                continue
            await self.process_message(message, db)

    async def run(self):
        base_delay = 1.0
        max_delay = 60.0
        retries = 0
        
        async with aiosqlite.connect(DB_FILE, timeout=5.0) as db:
            await db.execute("PRAGMA journal_mode = WAL;")
            await db.execute("PRAGMA busy_timeout = 5000;")
            
            await self.db_manager.load_watermark(db, INST_ID)
            logging.info(f"Resuming collection from last_ts: {self.db_manager.last_closed_ts}")

            while True:
                try:
                    logging.info(f"Connecting to OKX WebSocket (Attempt {retries})...")
                    async with websockets.connect(OKX_WS_URL) as ws:
                        retries = 0 # reset on success
                        
                        # Subscribe
                        sub_msg = {
                            "op": "subscribe",
                            "args": [{"channel": "candle1m", "instId": INST_ID}]
                        }
                        await ws.send(json.dumps(sub_msg))
                        logging.info(f"Subscribed to candle1m for {INST_ID}")

                        await self._receive_loop(ws, db)

                except (websockets.ConnectionClosed, ConnectionRefusedError, Exception) as e:
                    delay = min(base_delay * (2 ** retries), max_delay)
                    logging.warning(f"Connection lost or error ({e}). Retrying in {delay}s...")
                    await asyncio.sleep(delay)
                    retries += 1
