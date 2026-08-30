import aiosqlite
import logging
import time
from typing import Optional
from .models import OKXCandle

DB_FILE = "data/okx_market_data.db"

class DataIntegrityError(Exception):
    pass

class SourceRank:
    WS_CANDLE_CLOSED = 20
    REST_BACKFILL = 30
    REST_RECONCILE = 40

async def init_db(db_path: str = DB_FILE):
    import os
    dirname = os.path.dirname(db_path)
    if dirname:
        os.makedirs(dirname, exist_ok=True)
    async with aiosqlite.connect(db_path) as db:
        await db.execute("PRAGMA journal_mode = WAL;")
        await db.execute("PRAGMA synchronous = NORMAL;")
        await db.execute("PRAGMA busy_timeout = 5000;")

        # Canonical Truth Table
        await db.execute("""
        CREATE TABLE IF NOT EXISTS ohlcv_1m (
            inst_id TEXT NOT NULL,
            bar TEXT NOT NULL,
            ts INTEGER NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            volume REAL NOT NULL,
            vol_ccy REAL,
            vol_ccy_quote REAL,
            confirm INTEGER NOT NULL CHECK(confirm = 1),
            source TEXT NOT NULL,
            source_rank INTEGER NOT NULL,
            written_at_ms INTEGER NOT NULL,

            CHECK(ts % 60000 = 0),
            CHECK(high >= low),
            CHECK(high >= open),
            CHECK(high >= close),
            CHECK(low <= open),
            CHECK(low <= close),
            CHECK(volume >= 0),

            PRIMARY KEY(inst_id, bar, ts)
        ) STRICT;
        """)

        # Live Updates Table
        await db.execute("""
        CREATE TABLE IF NOT EXISTS ohlcv_1m_live_updates (
            inst_id TEXT NOT NULL,
            bar TEXT NOT NULL,
            ts INTEGER NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            volume REAL NOT NULL,
            vol_ccy REAL,
            vol_ccy_quote REAL,
            confirm INTEGER NOT NULL CHECK(confirm = 0),
            source TEXT NOT NULL,
            written_at_ms INTEGER NOT NULL,

            CHECK(ts % 60000 = 0),
            CHECK(high >= low),
            CHECK(high >= open),
            CHECK(high >= close),
            CHECK(low <= open),
            CHECK(low <= close),
            CHECK(volume >= 0),

            PRIMARY KEY(inst_id, bar, ts)
        ) STRICT;
        """)

        # Gap Tracking
        await db.execute("""
        CREATE TABLE IF NOT EXISTS missing_data_gaps (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            inst_id TEXT NOT NULL,
            bar TEXT NOT NULL,
            gap_start_ts INTEGER NOT NULL,
            gap_end_ts INTEGER NOT NULL,
            status TEXT NOT NULL CHECK(status IN ('PENDING', 'RESOLVED', 'PARTIAL', 'FAILED')),
            created_at_ms INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL
        ) STRICT;
        """)

        # Collector State
        await db.execute("""
        CREATE TABLE IF NOT EXISTS collector_state (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL,
            updated_at_ms INTEGER NOT NULL
        ) STRICT;
        """)

        # Bot Decisions
        await db.execute("""
        CREATE TABLE IF NOT EXISTS bot_decisions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            bot_name TEXT NOT NULL,
            inst_id TEXT NOT NULL,
            bar TEXT NOT NULL,
            candle_ts INTEGER NOT NULL,
            decision TEXT NOT NULL CHECK(decision IN ('LONG', 'SHORT', 'FLAT')),
            confidence REAL NOT NULL,
            reason_json TEXT NOT NULL,
            created_at_ms INTEGER NOT NULL
        ) STRICT;
        """)

        await db.commit()
        logging.info("Database initialized with WAL and STRICT schema.")

class DatabaseManager:
    def __init__(self, db_path: str = DB_FILE):
        self.db_path = db_path
        self.last_closed_ts: dict[str, int] = {}

    async def _get_max_ts(self, db: aiosqlite.Connection, inst_id: str) -> Optional[int]:
        cursor = await db.execute("SELECT MAX(ts) FROM ohlcv_1m WHERE inst_id = ?", (inst_id,))
        row = await cursor.fetchone()
        return row[0] if row else None

    async def load_watermark(self, db: aiosqlite.Connection, inst_id: str):
        cursor = await db.execute("SELECT value FROM collector_state WHERE key = ?", (f"last_closed_ts_{inst_id}",))
        row = await cursor.fetchone()
        if row:
            try:
                self.last_closed_ts[inst_id] = int(row[0])
            except ValueError:
                val = await self._get_max_ts(db, inst_id)
                if val is not None:
                    self.last_closed_ts[inst_id] = val
        else:
            val = await self._get_max_ts(db, inst_id)
            if val is not None:
                self.last_closed_ts[inst_id] = val

    async def update_watermark(self, db: aiosqlite.Connection, inst_id: str, new_ts: int):
        self.last_closed_ts[inst_id] = new_ts
        await db.execute("""
            INSERT OR REPLACE INTO collector_state (key, value, updated_at_ms)
            VALUES (?, ?, ?)
        """, (f"last_closed_ts_{inst_id}", str(new_ts), int(time.time() * 1000)))

    async def insert_canonical(self, db: aiosqlite.Connection, candle: OKXCandle, source: str, source_rank: int):
        # 2. Canonical DB Write Guard
        if candle.confirm != 1:
            raise DataIntegrityError(f"Cannot insert confirm={candle.confirm} into canonical table ohlcv_1m")

        # 3. Source-Rank Protection (Upsert only if excluded.source_rank > ohlcv_1m.source_rank)
        await db.execute("""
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
        """, (
            candle.inst_id, candle.bar, candle.ts, candle.open, candle.high, 
            candle.low, candle.close, candle.volume, candle.vol_ccy, candle.vol_ccy_quote, 
            candle.confirm, source, source_rank, int(time.time() * 1000)
        ))

        # 3b. Live-table hygiene (Repair 3): a finalized candle must not leave a
        # stale live-update row behind that consumers could mistake for current
        # unresolved state. Deletion is the simple lifecycle; unrelated live
        # rows are untouched.
        await db.execute(
            "DELETE FROM ohlcv_1m_live_updates WHERE inst_id = ? AND bar = ? AND ts = ?",
            (candle.inst_id, candle.bar, candle.ts)
        )

        # 4. Monotonic Watermark / Gap Logic
        if candle.inst_id not in self.last_closed_ts:
            await self.load_watermark(db, candle.inst_id)

        if candle.inst_id in self.last_closed_ts and self.last_closed_ts[candle.inst_id] is not None:
            last_ts = self.last_closed_ts[candle.inst_id]
            if candle.ts == last_ts:
                # duplicate candle does not move watermark
                pass
            elif candle.ts < last_ts:
                # out-of-order candle does not move watermark
                pass
            elif candle.ts - last_ts == 60000:
                # Perfect sequence
                await self.update_watermark(db, candle.inst_id, candle.ts)
            elif candle.ts - last_ts > 60000:
                # Forward skip logs PENDING gap
                gap_start_ts = last_ts + 60000
                gap_end_ts = candle.ts - 60000
                await db.execute("""
                    INSERT INTO missing_data_gaps (inst_id, bar, gap_start_ts, gap_end_ts, status, created_at_ms, updated_at_ms)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """, (candle.inst_id, candle.bar, gap_start_ts, gap_end_ts, 'PENDING', int(time.time() * 1000), int(time.time() * 1000)))
                logging.warning(f"Detected forward skip for {candle.inst_id}. Logged gap {gap_start_ts} to {gap_end_ts}.")
                await self.update_watermark(db, candle.inst_id, candle.ts)
        else:
            # Very first candle ever
            await self.update_watermark(db, candle.inst_id, candle.ts)

    async def insert_live(self, db: aiosqlite.Connection, candle: OKXCandle, source: str):
        # 2. Canonical DB Write Guard
        if candle.confirm != 0:
            raise DataIntegrityError(f"Cannot insert confirm={candle.confirm} into live table ohlcv_1m_live_updates")

        await db.execute("""
            INSERT OR REPLACE INTO ohlcv_1m_live_updates 
            (inst_id, bar, ts, open, high, low, close, volume, vol_ccy, vol_ccy_quote, confirm, source, written_at_ms)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            candle.inst_id, candle.bar, candle.ts, candle.open, candle.high, 
            candle.low, candle.close, candle.volume, candle.vol_ccy, candle.vol_ccy_quote, 
            candle.confirm, source, int(time.time() * 1000)
        ))
