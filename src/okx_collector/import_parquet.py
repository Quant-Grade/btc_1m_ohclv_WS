import pandas as pd
import sqlite3
import time
import os
import glob
from okx_collector.db import DB_FILE, SourceRank

def import_parquet_files():
    # Find all parquet files in the root directory
    parquet_files = glob.glob("*.parquet")
    if not parquet_files:
        print("No .parquet files found in the current directory.")
        return

    print(f"Found {len(parquet_files)} parquet files: {parquet_files}")
    
    from okx_collector.db import init_db
    import asyncio
    if not os.path.exists(DB_FILE):
        asyncio.run(init_db())
    
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    
    total_inserted = 0

    for file in parquet_files:
        print(f"Processing {file}...")
        df = pd.read_parquet(file)
        
        # Filter for confirm=1 only
        df = df[df['confirm'] == 1].copy()
        
        # Convert timestamp from datetime64[ms, UTC] to integer milliseconds
        df['ts'] = df['ts'].astype('int64')
        
        # Add required columns
        df['source'] = 'PARQUET_IMPORT'
        df['source_rank'] = SourceRank.REST_BACKFILL # Rank 30
        df['written_at_ms'] = int(time.time() * 1000)
        
        # Rename columns to match schema
        df = df.rename(columns={
            'instId': 'inst_id',
            'volume_ccy': 'vol_ccy',
            'volume_ccy_quote': 'vol_ccy_quote'
        })
        
        # Select and order columns exactly as expected by the INSERT statement
        columns = [
            'inst_id', 'bar', 'ts', 'open', 'high', 'low', 'close', 
            'volume', 'vol_ccy', 'vol_ccy_quote', 'confirm', 
            'source', 'source_rank', 'written_at_ms'
        ]
        
        # Extract to list of tuples for executemany
        data_tuples = list(df[columns].itertuples(index=False, name=None))
        
        print(f"  Prepared {len(data_tuples)} rows for insertion.")
        
        # Bulk Upsert
        query = """
            INSERT INTO ohlcv_1m 
            (inst_id, bar, ts, open, high, low, close, volume, vol_ccy, vol_ccy_quote, confirm, source, source_rank, written_at_ms)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(inst_id, bar, ts) DO UPDATE SET
                open=excluded.open,
                high=excluded.high,
                low=excluded.low,
                close=excluded.close,
                volume=excluded.volume,
                vol_ccy=excluded.vol_ccy,
                vol_ccy_quote=excluded.vol_ccy_quote,
                confirm=excluded.confirm,
                source=excluded.source,
                source_rank=excluded.source_rank,
                written_at_ms=excluded.written_at_ms
            WHERE excluded.source_rank > ohlcv_1m.source_rank;
        """
        
        cursor.executemany(query, data_tuples)
        conn.commit()
        
        total_inserted += len(data_tuples)
        print(f"  Successfully inserted/upserted from {file}.")

    # Update collector state watermark to the max timestamp we just imported
    cursor.execute("SELECT MAX(ts) FROM ohlcv_1m WHERE inst_id = 'BTC-USDT-SWAP'")
    max_ts = cursor.fetchone()[0]
    if max_ts:
        cursor.execute("""
            INSERT OR REPLACE INTO collector_state (key, value, updated_at_ms)
            VALUES (?, ?, ?)
        """, (f"last_closed_ts_BTC-USDT-SWAP", str(max_ts), int(time.time() * 1000)))
        conn.commit()
        print(f"\nUpdated global watermark to {max_ts}.")

    conn.close()
    print(f"\nCompleted! Processed a total of {total_inserted} rows across {len(parquet_files)} files.")

if __name__ == "__main__":
    import sys
    # Add root to pythonpath
    sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    import_parquet_files()
