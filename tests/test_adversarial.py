"""
Adversarial tests for the OKX collector — updated to the CURRENT production
interface.

REPAIR 2 note: production (collector.process_message) transforms the raw OKX
9-element array into a DICT and validates with OKXCandle.model_validate(dict).
The old tests validated raw 9-element LISTS against the model — that was the
stale interface and is why they failed. All constructions below now mirror the
production transform path.
"""
import pytest
import asyncio
import time
import os
import sqlite3
import aiosqlite
from pydantic import ValidationError

from src.okx_collector.models import OKXCandle
from src.okx_collector.db import DatabaseManager, init_db, DataIntegrityError, SourceRank
from src.okx_collector.collector import CollectorEngine
from src.okx_collector.bot import BotEngine
from src.okx_collector.rate_limiter import RateLimiter
from src.okx_collector.verify_db import verify_db

TEST_DB = "data/test_okx_market_data.db"
VALID_TS = 1700000040000  # Cleanly divisible by 60000


def candle_dict(ts=VALID_TS, o=65000.0, h=65000.0, l=65000.0, c=65000.0,
                vol=1.0, vc=1.0, vcq=1.0, confirm=1,
                inst_id="BTC-USDT-SWAP", bar="1m"):
    """Build a candle dict EXACTLY as collector.process_message does."""
    return {
        "inst_id": inst_id, "bar": bar, "ts": ts,
        "open": o, "high": h, "low": l, "close": c,
        "volume": vol, "vol_ccy": vc, "vol_ccy_quote": vcq,
        "confirm": confirm,
    }


@pytest.fixture(autouse=True)
def setup_db():
    if os.path.exists(TEST_DB):
        os.remove(TEST_DB)
    asyncio.run(init_db(TEST_DB))
    yield
    if os.path.exists(TEST_DB):
        os.remove(TEST_DB)


# --- 1. Validator Attacks (production dict interface) ---
def test_validator_missing_fields():
    # A truncated/incomplete payload (old 3-element array style) must fail
    # with ValidationError under the current dict-based interface.
    with pytest.raises(ValidationError):
        OKXCandle.model_validate({"ts": VALID_TS, "open": 65000, "high": 65100})


def test_validator_bad_ohlc():
    with pytest.raises(ValueError, match="high cannot be less than low"):
        OKXCandle.model_validate(candle_dict(o=65000.0, h=64000.0, l=66000.0, c=65000.0))


def test_validator_non_minute_ts():
    with pytest.raises(ValueError, match="is not minute-aligned"):
        OKXCandle.model_validate(candle_dict(ts=1700000033000))


def test_validator_bad_confirm():
    with pytest.raises(ValueError, match="Input should be less than or equal to 1"):
        OKXCandle.model_validate(candle_dict(confirm=2))


def test_validator_negative_volume():
    with pytest.raises(ValueError, match="Input should be greater than or equal to 0"):
        OKXCandle.model_validate(candle_dict(vol=-1.0))


# --- 2. DB Guard Attacks ---
@pytest.mark.asyncio
async def test_db_guard_confirm_0_rejected_from_canonical():
    db_mgr = DatabaseManager(TEST_DB)
    candle = OKXCandle.model_validate(candle_dict(confirm=0))
    async with aiosqlite.connect(TEST_DB) as db:
        with pytest.raises(DataIntegrityError):
            await db_mgr.insert_canonical(db, candle, "WS_CANDLE_CLOSED", SourceRank.WS_CANDLE_CLOSED)


@pytest.mark.asyncio
async def test_db_guard_confirm_0_allowed_in_live():
    db_mgr = DatabaseManager(TEST_DB)
    candle = OKXCandle.model_validate(candle_dict(confirm=0))
    async with aiosqlite.connect(TEST_DB) as db:
        await db_mgr.insert_live(db, candle, "WS_LIVE")
        await db.commit()
        cursor = await db.execute("SELECT COUNT(*) FROM ohlcv_1m_live_updates")
        assert (await cursor.fetchone())[0] == 1


@pytest.mark.asyncio
async def test_db_guard_source_rank_prevents_downgrade():
    db_mgr = DatabaseManager(TEST_DB)
    candle1 = OKXCandle.model_validate(candle_dict(o=65000.0))
    async with aiosqlite.connect(TEST_DB) as db:
        await db_mgr.insert_canonical(db, candle1, "REST_RECONCILE", SourceRank.REST_RECONCILE)
        await db.commit()

        candle2 = OKXCandle.model_validate(candle_dict(o=66000.0, h=66000.0, l=66000.0, c=66000.0))
        await db_mgr.insert_canonical(db, candle2, "WS_CANDLE_CLOSED", SourceRank.WS_CANDLE_CLOSED)
        await db.commit()

        cursor = await db.execute("SELECT open, source_rank FROM ohlcv_1m WHERE ts=?", (VALID_TS,))
        row = await cursor.fetchone()
        assert row[0] == 65000.0
        assert row[1] == SourceRank.REST_RECONCILE


# --- 3. Watermark Attacks ---
@pytest.mark.asyncio
async def test_watermark_duplicate_and_out_of_order():
    db_mgr = DatabaseManager(TEST_DB)
    async with aiosqlite.connect(TEST_DB) as db:
        c1 = OKXCandle.model_validate(candle_dict())
        await db_mgr.insert_canonical(db, c1, "WS", SourceRank.WS_CANDLE_CLOSED)
        assert db_mgr.last_closed_ts.get("BTC-USDT-SWAP") == VALID_TS

        # Duplicate does not move watermark
        await db_mgr.insert_canonical(db, c1, "WS", SourceRank.WS_CANDLE_CLOSED)
        assert db_mgr.last_closed_ts.get("BTC-USDT-SWAP") == VALID_TS

        # Out of order does not move watermark
        c_old = OKXCandle.model_validate(candle_dict(ts=VALID_TS - 60000))
        await db_mgr.insert_canonical(db, c_old, "WS", SourceRank.WS_CANDLE_CLOSED)
        assert db_mgr.last_closed_ts.get("BTC-USDT-SWAP") == VALID_TS


@pytest.mark.asyncio
async def test_watermark_forward_skip_logs_gap():
    db_mgr = DatabaseManager(TEST_DB)
    async with aiosqlite.connect(TEST_DB) as db:
        c1 = OKXCandle.model_validate(candle_dict())
        await db_mgr.insert_canonical(db, c1, "WS", SourceRank.WS_CANDLE_CLOSED)

        c2 = OKXCandle.model_validate(candle_dict(ts=VALID_TS + 180000))
        await db_mgr.insert_canonical(db, c2, "WS", SourceRank.WS_CANDLE_CLOSED)
        await db.commit()

        cursor = await db.execute("SELECT gap_start_ts, gap_end_ts FROM missing_data_gaps WHERE status='PENDING'")
        row = await cursor.fetchone()
        assert row is not None
        assert row[0] == VALID_TS + 60000
        assert row[1] == VALID_TS + 120000


# --- 4. Queue Attacks ---
@pytest.mark.asyncio
async def test_queue_full_does_not_deadlock_collector():
    q = asyncio.Queue(maxsize=1)
    db_mgr = DatabaseManager(TEST_DB)
    collector = CollectorEngine(q, db_mgr)

    async with aiosqlite.connect(TEST_DB) as db:
        c1 = OKXCandle.model_validate(candle_dict())
        c2 = OKXCandle.model_validate(candle_dict(ts=VALID_TS + 60000))

        await collector.insert_candle(db, c1)
        await collector.insert_candle(db, c2)

        assert q.qsize() == 1

        cursor = await db.execute("SELECT COUNT(*) FROM ohlcv_1m")
        count = (await cursor.fetchone())[0]
        assert count == 2


# --- 5. Verifier Attacks ---
def test_verify_db_exits_non_zero_on_gap():
    conn = sqlite3.connect(TEST_DB)
    conn.execute("INSERT INTO missing_data_gaps (inst_id, bar, gap_start_ts, gap_end_ts, status, created_at_ms, updated_at_ms) VALUES ('A','1m',0,0,'PENDING',0,0)")
    conn.commit()
    conn.close()

    with pytest.raises(SystemExit) as e:
        verify_db(TEST_DB)
    assert e.value.code == 1


def test_verify_db_exits_non_zero_on_bad_ohlc():
    conn = sqlite3.connect(TEST_DB)
    conn.execute("PRAGMA ignore_check_constraints = 1")
    conn.execute("INSERT INTO ohlcv_1m (inst_id, bar, ts, open, high, low, close, volume, vol_ccy, vol_ccy_quote, confirm, source, source_rank, written_at_ms) VALUES ('A','1m',60000, 10, 5, 20, 10, 0,0,0,1,'test',20,0)")
    conn.commit()
    conn.execute("PRAGMA ignore_check_constraints = 0")
    conn.close()

    with pytest.raises(SystemExit) as e:
        verify_db(TEST_DB)
    assert e.value.code == 1


# --- 6. RateLimiter Test ---
@pytest.mark.asyncio
async def test_rate_limiter_burst():
    limiter = RateLimiter(rate=2, per=1.0)
    start = time.monotonic()

    await limiter.wait()
    await limiter.wait()
    await limiter.wait()

    elapsed = time.monotonic() - start
    assert elapsed >= 0.45
