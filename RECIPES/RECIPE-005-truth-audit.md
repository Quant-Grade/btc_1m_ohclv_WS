# RECIPE 005 — Collector Truth Audit

## RECIPE NAME
Compact evidence audit of collector data truth

## PURPOSE
Produce a one-shot, read-only verdict on whether the stored market data is
trustworthy: structure, sequence, currency, live-table hygiene, tests, and a
spot cross-check against the exchange.

## INPUTS
- Production DB `data/okx_market_data.db`
- `src/okx_collector/freshness.py`, `src/okx_collector/verify_db.py`
- OKX REST (public, no auth): `https://www.okx.com/api/v5/market/history-candles`

## LOGIC
1. `PRAGMA integrity_check` → ok.
2. Duplicate finalized ts groups = 0 (PK should guarantee).
3. Impossible OHLC rows = 0; `confirm!=1` in canonical = 0; `ts%60000!=0` = 0.
4. Sequence: expected = (MAX−MIN)/60000 + 1 vs COUNT → missing count.
5. Freshness report → independent state; the governed V1 cycle demonstrated DEAD → FRESH when live collection resumed.
6. Live-table: stale live rows with canonical = should be 0 after RECIPE 002.
7. Tests: full suite 32/32.
8. REST spot check: for distributed stored timestamps, `history-candles?instId=BTC-USDT-SWAP&bar=1m&limit=5&after=<ts+60000>`; find the exact `ts` row and compare O/H/L/C numerically. The governed V1 freeze sample used 10 timestamps.

## OUTPUTS
A one-page truth verdict (integrity + sequence + freshness + hygiene + tests + cross-check).

## TRUTH CONDITIONS
- Cross-check counts only exact-ts matches; absence of a minute in REST response is reported, not assumed equal.
- Freshness is a separate dimension from historical integrity.
- All queries are read-only.

## FAILURE MODES
- Claiming "all candles match OKX" when only a sample matched.
- Treating REST missing-minute as a DB error (it may be a zero-volume minute or REST retention).

## TEST
Run once after any repair; re-run for regression. V1 freeze evidence on 2026-08-30:
integrity ok, 0 dups, 0 bad OHLC, 0 missing minutes, freshness FRESH during live collection, live leftovers 0, 32/32 tests, 10/10 distributed REST exact O/H/L/C matches.

## FILES
- `src/okx_collector/verify_db.py`, `src/okx_collector/freshness.py`
- commands: `.venv/bin/python -m src.okx_collector.verify_db --db data/okx_market_data.db`
