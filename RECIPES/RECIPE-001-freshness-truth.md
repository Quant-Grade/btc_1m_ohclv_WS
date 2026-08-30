# RECIPE 001 — Data Freshness / Staleness Truth

## RECIPE NAME
Freshness truth for a 1-minute candle collector

## PURPOSE
Stop the verifier from claiming "database truth is intact" as if that implied
CURRENT data. Historical integrity and currency are separate dimensions; a
perfectly intact DB can be DEAD. This recipe classifies data currency from
DB evidence.

## INPUTS
- SQLite DB with tables: `ohlcv_1m`, `ohlcv_1m_live_updates`, `collector_state`, `missing_data_gaps`
- `src/okx_collector/freshness.py` (module)
- Configurable thresholds: `FRESH_MAX_AGE_S=180`, `DEGRADED_MAX_AGE_S=300`, `STALE_MAX_AGE_S=900`, `RUNNING_EVIDENCE_MAX_AGE_S=600`
- AGE SEMANTICS: age = now − MAX(ts), where ts = candle OPEN timestamp. A healthy finalized 1m candle sits 60–120s behind wall clock; 180s grace = FRESH; 15+ min behind = STALE/DEAD (not usable participation info).

## LOGIC
1. Read `MAX(ts)` from `ohlcv_1m` (latest finalized candle). ts is the CANDLE OPEN time.
2. Age = now_ms − latest_ts. Classify: FRESH ≤180s, DEGRADED ≤300s, STALE ≤900s, DEAD >900s, UNKNOWN if no rows.
3. Write-evidence proxy for "collector running": max `written_at_ms` across canonical/live/state rows; ≤10 min ⇒ EVIDENCE_ACTIVE else EVIDENCE_STALE.
4. REST-repair evidence proxy: `MAX(updated_at_ms)` of `missing_data_gaps` where status='RESOLVED'.
5. `verify_db.py` prints integrity verdict AND a freshness section; exit code still reflects historical integrity only.

## OUTPUTS
`FreshnessReport` (JSON or human): state, latest ts/age, WS write evidence, REST repair evidence, running evidence, current UTC.

## TRUTH CONDITIONS
- Freshness is ALWAYS computed from data evidence, never from file presence.
- The report must label proxies as proxies ("latest WS write evidence"), not claim PID-level certainty.
- Historical PASS and freshness STALE/DEAD can coexist and both be true.

## FAILURE MODES
- Claiming FRESH from write evidence alone while candle ts is old (backfill can write recent rows with old ts — classification uses candle ts, which is correct).
- Calling a stopped collector "running" — evidence-based state only.

## TEST
`python -m pytest tests/test_truth_boundaries.py -k freshness -v` (states, boundaries, fresh/stale/empty DB reports).

## FILES
- `src/okx_collector/freshness.py` (new)
- `src/okx_collector/verify_db.py` (freshness section added)
