# RECIPE 002 — Live-Update Table Hygiene

## RECIPE NAME
Finalized-candle cleanup of stale live-update rows

## PURPOSE
`ohlcv_1m_live_updates` must represent ONLY genuinely unresolved/current candle
state. Before this fix, finalized candles left stale live rows behind
(26,710 found in the production DB on 2026-08-30) — consumers could mistake
historical leftovers for current live state.

## INPUTS
- `src/okx_collector/db.py` → `DatabaseManager.insert_canonical`
- SQLite DB with `ohlcv_1m` (canonical, confirm=1) and `ohlcv_1m_live_updates` (confirm=0)

## LOGIC
1. In `insert_canonical` (which already guards `confirm==1`), after the canonical upsert, run:
   `DELETE FROM ohlcv_1m_live_updates WHERE inst_id=? AND bar=? AND ts=?`
   for the candle being finalized.
2. Deletion is the preferred lifecycle (no archive system). Unrelated live rows are untouched because the delete is keyed on exact `(inst_id, bar, ts)`.
3. Backlog cleanup (one-off, idempotent): delete live rows where a canonical row exists; dump them to a CSV first as a reversible receipt.

## OUTPUTS
- Clean live table (only unresolved rows remain)
- Regression test proving the 6-step lifecycle
- (Backlog) CSV receipt `data/live_updates_stale_backup_<date>.csv`

## TRUTH CONDITIONS
- Only rows with an existing finalized canonical row are ever deleted.
- A live row WITHOUT a canonical row is never deleted.
- Canonical data is never modified by this recipe.

## FAILURE MODES
- Deleting live rows that have no canonical (would lose current state) — prevented by the EXISTS guard.
- Consumers relying on live rows as history — they should read canonical.

## TEST
`tests/test_truth_boundaries.py::test_live_table_lifecycle_finalized_cleans_live_row`
`tests/test_truth_boundaries.py::test_repair_gap_backfills_and_marks_resolved` (REST path also cleans).

## FILES
- `src/okx_collector/db.py` (delete added in `insert_canonical`)
- `tests/test_truth_boundaries.py` (lifecycle + REST-path tests)
