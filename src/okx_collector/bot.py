import asyncio
import collections
import json
import logging
import time
import traceback
import aiosqlite
from .models import OKXCandle
from .db import DB_FILE

INST_ID = "BTC-USDT-SWAP"
WARMUP_PERIODS = 200

class BotEngine:
    def __init__(self, queue: asyncio.Queue, bot_name: str = "SMA_Crossover_Bot"):
        self.queue = queue
        self.bot_name = bot_name
        self.history = collections.deque(maxlen=WARMUP_PERIODS)

    async def warm_up(self):
        logging.info(f"[{self.bot_name}] Starting historical warm-up...")
        try:
            async with aiosqlite.connect(DB_FILE, timeout=5.0) as db:
                await db.execute("PRAGMA journal_mode = WAL;")
                
                cursor = await db.execute(f"""
                    SELECT ts, close FROM ohlcv_1m 
                    WHERE inst_id = ? AND confirm = 1
                    ORDER BY ts DESC LIMIT {WARMUP_PERIODS}
                """, (INST_ID,))
                
                rows = await cursor.fetchall()
                for row in reversed(rows):
                    self.history.append({'ts': row[0], 'close': row[1]})
                
                logging.info(f"[{self.bot_name}] Warm-up complete. Loaded {len(self.history)} candles into memory.")
        except Exception as e:
            logging.error(f"[{self.bot_name}] Error during warm-up: {e}")

    def calculate_setup(self, new_candle: OKXCandle) -> str:
        if len(self.history) < 10:
            return "FLAT"
        
        prev_close = self.history[-2]['close']
        curr_close = new_candle.close
        pct_change = (curr_close - prev_close) / prev_close
        
        if pct_change > 0.005: return "LONG"
        elif pct_change < -0.005: return "SHORT"
        return "FLAT"

    async def execute_decision(self, candle: OKXCandle, decision: str, confidence: float, reason: dict):
        try:
            async with aiosqlite.connect(DB_FILE, timeout=5.0) as db:
                await db.execute("PRAGMA journal_mode = WAL;")
                await db.execute("""
                    INSERT INTO bot_decisions (bot_name, inst_id, bar, candle_ts, decision, confidence, reason_json, created_at_ms)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    self.bot_name, candle.inst_id, candle.bar, candle.ts, decision, confidence,
                    json.dumps(reason), int(time.time() * 1000)
                ))
                await db.commit()
                logging.warning(f"[{self.bot_name}] DECISION RECORDED: {decision} (conf: {confidence}) at {candle.ts}")
        except Exception as e:
            logging.error(f"[{self.bot_name}] Failed to write decision: {e}")

    async def run(self):
        await self.warm_up()
        logging.info(f"[{self.bot_name}] Listening to live event bus...")
        while True:
            try:
                new_candle: OKXCandle = await self.queue.get()
                self.history.append({'ts': new_candle.ts, 'close': new_candle.close})
                decision = self.calculate_setup(new_candle)
                
                if decision != "FLAT":
                    reason = {"trigger": "dummy_pct_jump", "val": new_candle.close, "prev": self.history[-2]['close']}
                    confidence = 0.85 # Dummy confidence metric
                    await self.execute_decision(new_candle, decision, confidence, reason)
            except Exception as e:
                # 5. Event Queue Isolation: bot exception writes audit event and does not corrupt canonical DB
                logging.error(f"AUDIT EVENT: [{self.bot_name}] Unhandled exception in bot loop: {e}")
                logging.error(traceback.format_exc())
                # Bot stays alive to catch next event, or we could exit, but collector keeps running either way.
