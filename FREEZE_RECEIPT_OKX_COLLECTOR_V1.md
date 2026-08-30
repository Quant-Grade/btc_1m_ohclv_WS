# Freeze Receipt — OKX Collector V1

## Freeze identity

- Freeze time (UTC): `2026-08-30T02:58:48Z`
- Purpose: preserve the governed, proven OKX BTC one-minute collector as a recoverable software and operating-knowledge baseline.
- Instrument: OKX `BTC-USDT-SWAP` (the current collector's perpetual-swap instrument).
- Interval/channel: one-minute candles via OKX `candle1m`.
- WebSocket source: `wss://ws.okx.com:8443/ws/v5/business`.
- REST role: public OKX market-history data is used for historical gap repair and exact-timestamp spot validation; it is not substituted for current WebSocket freshness.
- Proven code baseline commit: `6fffe5d52fc5d592ff69eaddc065b06c54663e2e`.
- Annotated freeze tag: `okx-btc-1m-collector-v1-proven`.

## Proven code baseline

The governed V1 cycle and the freeze verification establish the following software baseline:

- full suite executed with `.venv/bin/python -m pytest tests/ -q`: `32 passed in 4.68s`, `0 failed`, `0 skipped`;
- OKX WebSocket connected and produced live `BTC-USDT-SWAP` one-minute candles during the governed cycle;
- OKX application-level ping/pong heartbeat and reconnect behavior exist and are covered by six focused heartbeat/reconnect tests;
- freshness is independently classified, and the governed live cycle demonstrated `DEAD` → `FRESH`;
- the freeze-time database verifier independently reported `FRESH`, active collector evidence, and recent WebSocket write evidence;
- finalized (`confirm=1`) candles write to the canonical table, while unfinalized candles use temporary live state;
- canonical finalization removes the matching live-update row in the same database transaction;
- historical gap discovery and public-REST repair exist, with regression coverage and recent repair evidence in the operational database;
- the freeze-time database verification passed SQLite integrity, canonical-confirm, timestamp-alignment, OHLC-math, and unresolved-gap checks;
- the governed data audit reported zero duplicate finalized timestamps and zero impossible OHLC rows;
- the governed distributed OKX REST spot validation matched `10/10` sampled stored candles exactly on O/H/L/C at the same timestamp.

The 10/10 REST result is sample evidence, not a claim that every historical row was exhaustively compared with OKX.

## Mutable local market data

The proven code baseline is frozen in Git. The mutable local market-data state is intentionally not frozen in GitHub. In particular, the following remain local and untracked:

- `data/okx_market_data.db` and SQLite WAL/SHM/journal sidecars;
- Parquet history files;
- runtime and stale logs;
- stale-row and other operational backup CSVs;
- smoke/test databases, caches, virtual environments, and temporary outputs;
- the generated local system snapshot and its generic snapshot-generator script.

The tracked `data/.gitkeep` preserves the collector's expected data-directory path. No statement in this receipt should be read as claiming that the live SQLite database itself is permanently preserved by GitHub.

## Restore and operate

From WSL after cloning the repository:

```bash
python3.14 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python main.py
```

Run the frozen test suite:

```bash
.venv/bin/python -m pytest tests/ -q
```

Verify a restored or existing operational database without running repair:

```bash
.venv/bin/python -m src.okx_collector.verify_db --db data/okx_market_data.db
```
