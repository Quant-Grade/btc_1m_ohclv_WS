"""
Truth-boundary tests for the OKX collector (REPAIR 2 additions).

Covers the boundaries the mission requires:
- finalized candle handling            - unconfirmed candle handling
- duplicate handling                   - timestamp handling
- database write/read                  - REST repair regression
- freshness classification             - stale database detection
- current database detection           - live-table lifecycle (REPAIR 3)
- production WS message path (collector.process_message)
"""
import pytest
import asyncio
import json
import time
import os
import aiosqlite

from src.okx_collector.models import OKXCandle
from src.okx_collector.db import DatabaseManager, init_db, SourceRank
from src.okx_collector.collector import CollectorEngine
from src.okx_collector.repair_agent import RepairAgent
from src.okx_collector.rate_limiter import RateLimiter
from src.okx_collector.freshness import (
    freshness_report, classify_freshness,
    FRESH, DEGRADED, STALE, DEAD, UNKNOWN,
    FRESH_MAX_AGE_S, DEGRADED_MAX_AGE_S, STALE_MAX_AGE_S,
)

TEST_DB = "data/test_okx_market_data.db"
VALID_TS = 1700000040000


def candle_dict(ts=VALID_TS, o=65000.0, h=65000.0, l=65000.0, c=65000.0,
                vol=1.0, vc=1.0, vcq=1.0, confirm=1,
                inst_id="BTC-USDT-SWAP", bar="1m"):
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


# ---------------------------------------------------------------------------
# Production-path message parsing (collector.process_message)
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_process_message_finalized_writes_canonical():
    """Raw OKX WS JSON (confirm=1) -> canonical ohlcv_1m row via production path."""
    collector = CollectorEngine(asyncio.Queue(), DatabaseManager(TEST_DB))
    msg = json.dumps({
        "arg": {"channel": "candle1m", "instId": "BTC-USDT-SWAP"},
        "data": [[VALID_TS, "65000.0", "65100.0", "64900.0", "65050.0",
                  "1.5", "0.0001", "150.0", "1"]],
    })
    async with aiosqlite.connect(TEST_DB) as db:
        await collector.process_message(msg, db)
        await db.commit()
        cur = await db.execute("SELECT ts, open, high, low, close, confirm FROM ohlcv_1m WHERE ts=?", (VALID_TS,))
        row = await cur.fetchone()
        assert row is not None
        assert row[0] == VALID_TS
        assert row[1] == 65000.0
        assert row[5] == 1


@pytest.mark.asyncio
async def test_process_message_unconfirmed_writes_live():
    """Raw OKX WS JSON (confirm=0) -> live table, NOT canonical."""
    collector = CollectorEngine(asyncio.Queue(), DatabaseManager(TEST_DB))
    msg = json.dumps({
        "arg": {"channel": "candle1m", "instId": "BTC-USDT-SWAP"},
        "data": [[VALID_TS, "65000.0", "65100.0", "64900.0", "65050.0",
                  "1.5", "0.0001", "150.0", "0"]],
    })
    async with aiosqlite.connect(TEST_DB) as db:
        await collector.process_message(msg, db)
        await db.commit()
        cur = await db.execute("SELECT COUNT(*) FROM ohlcv_1m WHERE ts=?", (VALID_TS,))
        assert (await cur.fetchone())[0] == 0
        cur = await db.execute("SELECT COUNT(*) FROM ohlcv_1m_live_updates WHERE ts=?", (VALID_TS,))
        assert (await cur.fetchone())[0] == 1


# ---------------------------------------------------------------------------
# REPAIR 3 regression: live-table lifecycle
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_live_table_lifecycle_finalized_cleans_live_row():
    db_mgr = DatabaseManager(TEST_DB)
    live_c = OKXCandle.model_validate(candle_dict(ts=VALID_TS, confirm=0))
    other_c = OKXCandle.model_validate(candle_dict(ts=VALID_TS + 60000, confirm=0))
    fin_c = OKXCandle.model_validate(candle_dict(ts=VALID_TS, confirm=1))

    async with aiosqlite.connect(TEST_DB) as db:
        # 1. live update arrives
        await db_mgr.insert_live(db, live_c, "WS_LIVE")
        await db_mgr.insert_live(db, other_c, "WS_LIVE")
        await db.commit()
        cur = await db.execute("SELECT COUNT(*) FROM ohlcv_1m_live_updates WHERE ts=?", (VALID_TS,))
        assert (await cur.fetchone())[0] == 1

        # 2. finalized candle arrives
        await db_mgr.insert_canonical(db, fin_c, "WS_CANDLE_CLOSED", SourceRank.WS_CANDLE_CLOSED)
        await db.commit()

        # 3. canonical finalized exists
        cur = await db.execute("SELECT COUNT(*) FROM ohlcv_1m WHERE ts=?", (VALID_TS,))
        assert (await cur.fetchone())[0] == 1

        # 4. matching live row removed
        cur = await db.execute("SELECT COUNT(*) FROM ohlcv_1m_live_updates WHERE ts=?", (VALID_TS,))
        assert (await cur.fetchone())[0] == 0

        # 5. unrelated live rows unaffected
        cur = await db.execute("SELECT COUNT(*) FROM ohlcv_1m_live_updates WHERE ts=?", (VALID_TS + 60000,))
        assert (await cur.fetchone())[0] == 1


# ---------------------------------------------------------------------------
# Duplicate / timestamp / write-read
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_duplicate_finalized_ts_does_not_duplicate_rows():
    db_mgr = DatabaseManager(TEST_DB)
    c = OKXCandle.model_validate(candle_dict())
    async with aiosqlite.connect(TEST_DB) as db:
        await db_mgr.insert_canonical(db, c, "WS", SourceRank.WS_CANDLE_CLOSED)
        await db_mgr.insert_canonical(db, c, "WS", SourceRank.WS_CANDLE_CLOSED)
        await db.commit()
        cur = await db.execute("SELECT COUNT(*) FROM ohlcv_1m WHERE ts=?", (VALID_TS,))
        assert (await cur.fetchone())[0] == 1


@pytest.mark.asyncio
async def test_canonical_and_live_delete_are_same_transaction():
    """REPAIR 3 atomicity proof: canonical insert + live-row delete share one
    SQLite transaction (aiosqlite deferred transaction, committed together by
    the caller). Rollback must undo BOTH — no 'canonical committed, stale live
    row remains' window."""
    db_mgr = DatabaseManager(TEST_DB)
    live = OKXCandle.model_validate(candle_dict(ts=VALID_TS, confirm=0))
    fin = OKXCandle.model_validate(candle_dict(ts=VALID_TS, confirm=1))
    async with aiosqlite.connect(TEST_DB) as db:
        await db_mgr.insert_live(db, live, "WS_LIVE")
        await db.commit()

        # canonical insert WITHOUT commit
        await db_mgr.insert_canonical(db, fin, "WS_CANDLE_CLOSED", SourceRank.WS_CANDLE_CLOSED)

        # same connection sees both effects together (uncommitted)
        cur = await db.execute("SELECT COUNT(*) FROM ohlcv_1m WHERE ts=?", (VALID_TS,))
        assert (await cur.fetchone())[0] == 1
        cur = await db.execute("SELECT COUNT(*) FROM ohlcv_1m_live_updates WHERE ts=?", (VALID_TS,))
        assert (await cur.fetchone())[0] == 0

        await db.rollback()

        # rollback undoes BOTH: no canonical, live row survives
        cur = await db.execute("SELECT COUNT(*) FROM ohlcv_1m WHERE ts=?", (VALID_TS,))
        assert (await cur.fetchone())[0] == 0
        cur = await db.execute("SELECT COUNT(*) FROM ohlcv_1m_live_updates WHERE ts=?", (VALID_TS,))
        assert (await cur.fetchone())[0] == 1


@pytest.mark.asyncio
async def test_db_write_read_roundtrip():
    db_mgr = DatabaseManager(TEST_DB)
    c = OKXCandle.model_validate(candle_dict(o=100.5, h=110.25, l=99.0, c=105.75, vol=3.14))
    async with aiosqlite.connect(TEST_DB) as db:
        await db_mgr.insert_canonical(db, c, "WS", SourceRank.WS_CANDLE_CLOSED)
        await db.commit()
        cur = await db.execute(
            "SELECT open, high, low, close, volume, source, source_rank FROM ohlcv_1m WHERE ts=?",
            (VALID_TS,))
        row = await cur.fetchone()
        assert row == (100.5, 110.25, 99.0, 105.75, 3.14, "WS", SourceRank.WS_CANDLE_CLOSED)


# ---------------------------------------------------------------------------
# REST repair regression (no network — fake session)
# ---------------------------------------------------------------------------
class FakeResponse:
    def __init__(self, payload):
        self.payload = payload
        self.status = 200

    async def json(self):
        return {"code": "0", "data": self.payload}


class FakeResponseCM:
    """Matches aiohttp contract: session.get() returns an async context manager."""
    def __init__(self, payload):
        self.response = FakeResponse(payload)

    async def __aenter__(self):
        return self.response

    async def __aexit__(self, *args):
        return False


class FakeSession:
    """Returns pages in order; last page empty -> loop terminates."""
    def __init__(self, pages):
        self.pages = list(pages)
        self.calls = 0

    def get(self, url, params=None):  # not async: returns async CM, like aiohttp
        self.calls += 1
        payload = self.pages.pop(0) if self.pages else []
        return FakeResponseCM(payload)


@pytest.mark.asyncio
async def test_repair_gap_backfills_and_marks_resolved():
    gap_start = VALID_TS
    gap_end = VALID_TS + 120000
    # OKX history-candles format: [ts,o,h,l,c,vol,volCcy,volCcyQuote,confirm] (descending)
    page1 = [
        [gap_end, "65000", "65000", "65000", "65000", "1", "1", "1", "1"],
        [gap_end - 60000, "65000", "65000", "65000", "65000", "1", "1", "1", "1"],
    ]
    session = FakeSession([page1])

    db_mgr = DatabaseManager(TEST_DB)
    agent = RepairAgent(db_manager=db_mgr, rate_limiter=RateLimiter(rate=100, per=1.0))

    async with aiosqlite.connect(TEST_DB) as db:
        await db.execute(
            "INSERT INTO missing_data_gaps (inst_id, bar, gap_start_ts, gap_end_ts, status, created_at_ms, updated_at_ms) "
            "VALUES ('BTC-USDT-SWAP','1m',?,?,'PENDING',0,0)",
            (gap_start, gap_end))
        await db.commit()
        cur = await db.execute("SELECT id FROM missing_data_gaps WHERE status='PENDING'")
        gap_id = (await cur.fetchone())[0]

        await agent.repair_gap(db, session, gap_id, "BTC-USDT-SWAP", gap_start, gap_end)
        await db.commit()

        # Both gap candles inserted as canonical
        cur = await db.execute("SELECT COUNT(*) FROM ohlcv_1m WHERE ts BETWEEN ? AND ?", (gap_start, gap_end))
        assert (await cur.fetchone())[0] == 2

        # Gap marked RESOLVED (gap repair remains unbroken)
        cur = await db.execute("SELECT status FROM missing_data_gaps WHERE id=?", (gap_id,))
        assert (await cur.fetchone())[0] == "RESOLVED"

        # No live rows left for repaired timestamps (hygiene works via REST path too)
        cur = await db.execute("SELECT COUNT(*) FROM ohlcv_1m_live_updates WHERE ts BETWEEN ? AND ?", (gap_start, gap_end))
        assert (await cur.fetchone())[0] == 0


# ---------------------------------------------------------------------------
# Freshness classification
# ---------------------------------------------------------------------------
NOW = 2_000_000_000_000  # fixed reference time (ms)

def test_freshness_no_data_unknown():
    assert classify_freshness(None, NOW) == UNKNOWN


def test_freshness_states_and_boundaries():
    assert classify_freshness(NOW - 60_000, NOW) == FRESH
    assert classify_freshness(NOW - FRESH_MAX_AGE_S * 1000, NOW) == FRESH
    assert classify_freshness(NOW - (FRESH_MAX_AGE_S * 1000 + 1_000), NOW) == DEGRADED
    assert classify_freshness(NOW - 300_000, NOW) == DEGRADED
    assert classify_freshness(NOW - DEGRADED_MAX_AGE_S * 1000, NOW) == DEGRADED
    assert classify_freshness(NOW - (DEGRADED_MAX_AGE_S * 1000 + 1_000), NOW) == STALE
    assert classify_freshness(NOW - 600_000, NOW) == STALE
    assert classify_freshness(NOW - STALE_MAX_AGE_S * 1000, NOW) == STALE
    assert classify_freshness(NOW - (STALE_MAX_AGE_S * 1000 + 1_000), NOW) == DEAD
    assert classify_freshness(NOW - 7200_000, NOW) == DEAD


@pytest.mark.asyncio
async def test_freshness_report_fresh_db(tmp_path):
    db = tmp_path / "fresh.db"
    await init_db(str(db))
    db_mgr = DatabaseManager(str(db))
    now = (int(time.time() * 1000) // 60000) * 60000  # minute-aligned
    c = OKXCandle.model_validate(candle_dict(ts=now - 60_000, confirm=1))
    async with aiosqlite.connect(str(db)) as conn:
        await db_mgr.insert_canonical(conn, c, "WS", SourceRank.WS_CANDLE_CLOSED)
        await conn.commit()
    rep = freshness_report(str(db), now_ms=now)
    assert rep.freshness_state == FRESH
    assert rep.latest_finalized_ts == now - 60_000
    assert rep.collector_running_state == "EVIDENCE_ACTIVE"


@pytest.mark.asyncio
async def test_freshness_report_stale_db(tmp_path):
    db = tmp_path / "stale.db"
    await init_db(str(db))
    db_mgr = DatabaseManager(str(db))
    now = (int(time.time() * 1000) // 60000) * 60000  # minute-aligned
    c = OKXCandle.model_validate(candle_dict(ts=now - 7200_000, confirm=1))
    async with aiosqlite.connect(str(db)) as conn:
        await db_mgr.insert_canonical(conn, c, "WS", SourceRank.WS_CANDLE_CLOSED)
        await conn.commit()
    rep = freshness_report(str(db), now_ms=now)
    assert rep.freshness_state == DEAD
    assert rep.latest_finalized_age_s >= 7200


@pytest.mark.asyncio
async def test_freshness_report_empty_db_unknown(tmp_path):
    db = tmp_path / "empty.db"
    await init_db(str(db))
    rep = freshness_report(str(db), now_ms=NOW)
    assert rep.freshness_state == UNKNOWN
    assert rep.total_canonical_rows == 0
