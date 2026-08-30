import asyncio
import os
import aiosqlite
from src.okx_collector.db import init_db, DatabaseManager, DataIntegrityError, SourceRank
from src.okx_collector.models import OKXCandle

SMOKE_DB = "smoke.db"

async def run_smoke():
    if os.path.exists(SMOKE_DB):
        os.remove(SMOKE_DB)
        
    print(f"Initializing schema in {SMOKE_DB}...")
    await init_db(SMOKE_DB)
    
    db_mgr = DatabaseManager(SMOKE_DB)
    
    valid_payload = {
        "inst_id": "BTC-USDT-SWAP", "bar": "1m", "ts": 1700000040000,
        "open": 65000.0, "high": 65000.0, "low": 65000.0, "close": 65000.0,
        "volume": 1.0, "vol_ccy": 1.0, "vol_ccy_quote": 1.0, "confirm": 1,
    }
    invalid_confirm_payload = dict(valid_payload, ts=1700000100000, confirm=0)
    
    print("Validating confirm=1 payload...")
    candle_valid = OKXCandle.model_validate(valid_payload)
    
    print("Validating confirm=0 payload...")
    candle_invalid = OKXCandle.model_validate(invalid_confirm_payload)

    async with aiosqlite.connect(SMOKE_DB) as db:
        print("Inserting valid confirm=1 into canonical table...")
        await db_mgr.insert_canonical(db, candle_valid, "WS_CANDLE_CLOSED", SourceRank.WS_CANDLE_CLOSED)
        await db.commit()
        print("Success: Valid candle inserted.")
        
        print("Attempting to insert confirm=0 into canonical table...")
        try:
            await db_mgr.insert_canonical(db, candle_invalid, "WS_CANDLE_CLOSED", SourceRank.WS_CANDLE_CLOSED)
            print("FAILED: Did not raise DataIntegrityError!")
        except DataIntegrityError as e:
            print(f"Success: Correctly rejected confirm=0 with error: {e}")

if __name__ == "__main__":
    asyncio.run(run_smoke())
