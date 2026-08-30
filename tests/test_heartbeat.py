"""
Heartbeat tests for the OKX collector (final pre-start patch).

Proves (offline, no network):
1. normal incoming messages do not cause unnecessary ping
2. inactivity causes ping
3. pong restores healthy state
4. missing pong causes reconnect/error path
5. collector resumes normal processing afterward (run()-level reconnect)
plus: server 'ping' is answered with 'pong' (OKX documented both directions).
"""
import pytest
import asyncio
import json
import os
import aiosqlite

from src.okx_collector.collector import CollectorEngine, HEARTBEAT_INTERVAL_S, PONG_TIMEOUT_S
from src.okx_collector.db import DatabaseManager, init_db
import src.okx_collector.collector as collector_module

TEST_DB = "data/test_okx_market_data.db"
VALID_TS = 1700000040000


def candle_msg(ts=VALID_TS, confirm=1):
    """Raw OKX WS JSON for candle1m."""
    return json.dumps({
        "arg": {"channel": "candle1m", "instId": "BTC-USDT-SWAP"},
        "data": [[ts, "65000.0", "65100.0", "64900.0", "65050.0",
                  "1.5", "0.0001", "150.0", str(confirm)]],
    })


class StopLoop(Exception):
    """Sentinel to end a test loop cleanly."""


class FakeWS:
    """recv() returns queued items; a TimeoutError instance simulates wait_for timeout."""
    def __init__(self, responses):
        self.responses = list(responses)
        self.sent = []

    async def recv(self):
        if not self.responses:
            raise StopLoop("out of responses")
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    async def send(self, msg):
        self.sent.append(msg)


@pytest.fixture(autouse=True)
def setup_db():
    if os.path.exists(TEST_DB):
        os.remove(TEST_DB)
    asyncio.run(init_db(TEST_DB))
    yield
    if os.path.exists(TEST_DB):
        os.remove(TEST_DB)


# 1. normal messages -> no unnecessary ping
@pytest.mark.asyncio
async def test_normal_messages_do_not_cause_unnecessary_ping():
    ws = FakeWS([candle_msg(VALID_TS), candle_msg(VALID_TS + 60000), StopLoop()])
    collector = CollectorEngine(asyncio.Queue(), DatabaseManager(TEST_DB))
    async with aiosqlite.connect(TEST_DB) as db:
        with pytest.raises(StopLoop):
            await collector._receive_loop(ws, db)
    assert "ping" not in ws.sent


# 2. inactivity -> ping
@pytest.mark.asyncio
async def test_inactivity_causes_ping():
    ws = FakeWS([asyncio.TimeoutError(), "pong", StopLoop()])
    collector = CollectorEngine(asyncio.Queue(), DatabaseManager(TEST_DB))
    async with aiosqlite.connect(TEST_DB) as db:
        with pytest.raises(StopLoop):
            await collector._receive_loop(ws, db)
    assert ws.sent == ["ping"]


# 3. pong restores healthy state and processing continues
@pytest.mark.asyncio
async def test_pong_restores_healthy_state():
    ws = FakeWS([asyncio.TimeoutError(), "pong", candle_msg(VALID_TS), StopLoop()])
    collector = CollectorEngine(asyncio.Queue(), DatabaseManager(TEST_DB))
    async with aiosqlite.connect(TEST_DB) as db:
        with pytest.raises(StopLoop):
            await collector._receive_loop(ws, db)
        # after pong, the next market message was processed into canonical
        cur = await db.execute("SELECT COUNT(*) FROM ohlcv_1m WHERE ts=?", (VALID_TS,))
        assert (await cur.fetchone())[0] == 1
    assert ws.sent == ["ping"]


# 4. missing pong -> ConnectionError (reconnect path)
@pytest.mark.asyncio
async def test_missing_pong_raises_reconnect_error():
    ws = FakeWS([asyncio.TimeoutError(), asyncio.TimeoutError()])
    collector = CollectorEngine(asyncio.Queue(), DatabaseManager(TEST_DB))
    async with aiosqlite.connect(TEST_DB) as db:
        with pytest.raises(ConnectionError):
            await collector._receive_loop(ws, db)
    assert ws.sent == ["ping"]


# extra: server 'ping' answered with 'pong'
@pytest.mark.asyncio
async def test_server_ping_answered_with_pong():
    ws = FakeWS(["ping", candle_msg(VALID_TS), StopLoop()])
    collector = CollectorEngine(asyncio.Queue(), DatabaseManager(TEST_DB))
    async with aiosqlite.connect(TEST_DB) as db:
        with pytest.raises(StopLoop):
            await collector._receive_loop(ws, db)
    assert "pong" in ws.sent


# 5. run()-level: connection dies on missing pong -> reconnects -> resumes processing
@pytest.mark.asyncio
async def test_reconnect_and_resume(tmp_path, monkeypatch):
    db = str(tmp_path / "hb.db")
    await init_db(db)
    monkeypatch.setattr(collector_module, "DB_FILE", db)
    collector = CollectorEngine(asyncio.Queue(), DatabaseManager(db))

    ws1 = FakeWS([asyncio.TimeoutError(), asyncio.TimeoutError()])  # ping -> no pong -> dead
    ws2 = FakeWS([candle_msg(VALID_TS, confirm=1), "ping", candle_msg(VALID_TS + 60000, confirm=1), StopLoop()])

    class FakeConnCM:
        def __init__(self, ws_):
            self.ws_ = ws_
        async def __aenter__(self):
            return self.ws_
        async def __aexit__(self, *a):
            return False

    class FakeConnector:
        def __init__(self, wss):
            self.wss = list(wss)
            self.i = 0
        def __call__(self, url):
            ws = self.wss[self.i]
            self.i += 1
            return FakeConnCM(ws)

    monkeypatch.setattr(collector_module.websockets, "connect", FakeConnector([ws1, ws2]))

    task = asyncio.create_task(collector.run())
    try:
        for _ in range(50):
            async with aiosqlite.connect(db) as conn:
                cur = await conn.execute("SELECT COUNT(*) FROM ohlcv_1m")
                n = (await cur.fetchone())[0]
            if n >= 2:
                break
            await asyncio.sleep(0.1)
    finally:
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass

    assert "ping" in ws1.sent              # first connection pinged (after subscribe)
    assert ws1.sent[-1] == "ping"          # and got no pong
    assert "pong" in ws2.sent              # second connection answered server ping
    async with aiosqlite.connect(db) as conn:
        cur = await conn.execute("SELECT COUNT(*) FROM ohlcv_1m")
        assert (await cur.fetchone())[0] == 2  # processing resumed after reconnect
