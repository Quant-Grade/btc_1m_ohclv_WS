# RECIPE 003 — Test Suite Against Current Production Interface

## RECIPE NAME
Repair stale tests to the production candle interface

## PURPOSE
The test suite constructed candles as raw 9-element LISTS
(`OKXCandle.model_validate([ts,o,h,l,c,vol,volCcy,volCcyQuote,confirm])`),
but production (`collector.process_message`) transforms the OKX array into a
DICT first. Result: 11/14 baseline tests failed with
"Input should be a valid dictionary or instance of OKXCandle".
Tests must exercise the production path, not a ghost interface.

## INPUTS
- `src/okx_collector/models.py` (OKXCandle — dict-based pydantic model)
- `src/okx_collector/collector.py` (production transform)
- `tests/test_adversarial.py`, `smoke_test.py` (stale list usage)

## LOGIC
1. Build candle dicts exactly as production does:
   `{inst_id, bar, ts, open, high, low, close, volume, vol_ccy, vol_ccy_quote, confirm}`
   then `OKXCandle.model_validate(dict)`.
2. Keep every adversarial scenario (bad OHLC, minute alignment, confirm range,
   negative volume, DB guards, watermark, queue, verifier exit codes).
3. Add production-path tests: feed raw OKX WS JSON to `collector.process_message`
   and assert canonical/live rows.
4. Add truth-boundary tests: duplicates, write/read round trip, freshness,
   live lifecycle, REST repair regression (fake session — no network).

## OUTPUTS
Green suite: 32 passed / 0 failed / 0 skipped (V1 freeze, 2026-08-30).

## TRUTH CONDITIONS
- Every test constructs candles through the production interface.
- No test asserts a behavior production does not have.
- No production code was changed to satisfy a test (the one production change,
  live-hygiene delete, is REPAIR 3, not test appeasement).

## FAILURE MODES
- Reverting to list-based construction (stale interface returns).
- Tests passing while exercising a mocked path that production never takes.

## TEST
`.venv/bin/python -m pytest tests/ -q` → expect 32 passed.

## FILES
- `tests/test_adversarial.py` (rewritten to dict interface)
- `tests/test_truth_boundaries.py` (new coverage)
- `smoke_test.py` (dict payloads)
- `pytest.ini` (asyncio_mode=auto)
