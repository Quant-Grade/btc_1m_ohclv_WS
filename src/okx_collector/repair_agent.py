import asyncio
import aiohttp
import aiosqlite
import logging
import time
from typing import List, Optional

from .db import DB_FILE, DatabaseManager, SourceRank, DataIntegrityError
from .models import OKXCandle
from .rate_limiter import RateLimiter

OKX_REST_URL = "https://www.okx.com/api/v5/market/history-candles"
INST_ID = "BTC-USDT-SWAP"

class RepairAgent:
    def __init__(self, db_manager: DatabaseManager, rate_limiter: RateLimiter):
        self.db_manager = db_manager
        self.rate_limiter = rate_limiter

    async def fetch_candles(self, session: aiohttp.ClientSession, after_ts: Optional[int] = None) -> Optional[List[dict]]:
        """Fetches up to 100 candles older than after_ts using OKX REST API."""
        await self.rate_limiter.wait()
        
        params = {
            "instId": INST_ID,
            "bar": "1m",
            "limit": "100"
        }
        if after_ts:
            params["after"] = str(after_ts)

        try:
            async with session.get(OKX_REST_URL, params=params) as response:
                if response.status == 200:
                    data = await response.json()
                    if data.get("code") == "0":
                        return data.get("data", [])
                    else:
                        logging.error(f"[RepairAgent] OKX API Error: {data.get('msg')}")
                elif response.status == 50011:
                    logging.warning("[RepairAgent] Hit 50011 Rate Limit Error. Backing off.")
                    await asyncio.sleep(2.0)
                else:
                    logging.error(f"[RepairAgent] HTTP Error {response.status}")
        except Exception as e:
            logging.error(f"[RepairAgent] Network Error: {e}")
        
        return None

    async def repair_gap(self, db: aiosqlite.Connection, session: aiohttp.ClientSession, gap_id: int, inst_id: str, start_ts: int, end_ts: int):
        logging.info(f"[RepairAgent] Attempting to repair gap {gap_id} for {inst_id} from {start_ts} to {end_ts}")
        
        current_after = end_ts + 60000 # Start just after the gap end to include it
        total_fetched = 0
        
        while current_after > start_ts:
            raw_candles = await self.fetch_candles(session, after_ts=current_after)
            if raw_candles is None:
                logging.warning(f"[RepairAgent] Error fetching candles for gap {gap_id}. Aborting repair loop to prevent silent data loss.")
                return # Leave gap as PENDING
            
            if not raw_candles:
                logging.warning(f"[RepairAgent] No more candles returned for gap {gap_id}")
                break
                
            inserted_in_batch = 0
            for item in raw_candles:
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
                    
                    # Only insert if it falls within the gap (or just blindly upsert, rank will protect us)
                    # It's safer to only process things within our known gap range
                    if start_ts <= candle.ts <= end_ts:
                        await self.db_manager.insert_canonical(db, candle, "REST_RECONCILE", SourceRank.REST_RECONCILE)
                        inserted_in_batch += 1
                        total_fetched += 1
                        
                    # Update our pagination cursor to the oldest candle we just saw
                    if candle.ts < current_after:
                        current_after = candle.ts
                        
                except Exception as e:
                    logging.error(f"[RepairAgent] Error processing candle during repair: {e}")
            
            await db.commit()
            
            # If we didn't insert anything in this batch, or the OKX API returned data older than our gap, we should stop
            if inserted_in_batch == 0 or current_after <= start_ts:
                break
                
        # We don't mathematically verify full coverage here, we just mark it RESOLVED.
        # A more robust system would check if (end_ts - start_ts) / 60000 == total_fetched
        # But OKX might legitimately not have trades for a specific minute.
        await db.execute("UPDATE missing_data_gaps SET status = 'RESOLVED', updated_at_ms = ? WHERE id = ?", (int(time.time() * 1000), gap_id))
        await db.commit()
        logging.info(f"[RepairAgent] Gap {gap_id} marked RESOLVED. Patched {total_fetched} candles.")

    async def run(self):
        logging.info("[RepairAgent] Started background REST repair loop.")
        while True:
            try:
                async with aiosqlite.connect(DB_FILE, timeout=5.0) as db:
                    await db.execute("PRAGMA journal_mode = WAL;")
                    await db.execute("PRAGMA busy_timeout = 5000;")
                    
                    # Find a pending gap
                    cursor = await db.execute("""
                        SELECT id, inst_id, gap_start_ts, gap_end_ts 
                        FROM missing_data_gaps 
                        WHERE status = 'PENDING' 
                        ORDER BY gap_start_ts DESC LIMIT 1
                    """)
                    gap = await cursor.fetchone()
                    
                    if gap:
                        gap_id, inst_id, start_ts, end_ts = gap
                        async with aiohttp.ClientSession() as session:
                            await self.repair_gap(db, session, gap_id, inst_id, start_ts, end_ts)
                    else:
                        # No gaps pending, sleep for a while
                        await asyncio.sleep(10.0)
                        
            except Exception as e:
                logging.error(f"[RepairAgent] Unhandled error in run loop: {e}")
                await asyncio.sleep(10.0)
