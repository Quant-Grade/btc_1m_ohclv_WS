# RECIPE 004 — Gap-Repair Regression (no network)

## RECIPE NAME
Offline regression for RepairAgent REST backfill

## PURPOSE
Gap repair is SOLID and operator-frozen — do NOT redesign it, but prove that
other changes (freshness, live hygiene) did not break it. This recipe runs the
repair path with a fake HTTP session so the test needs no network and no keys.

## INPUTS
- `src/okx_collector/repair_agent.py` → `RepairAgent.repair_gap`
- A SQLite DB with a `PENDING` row in `missing_data_gaps`
- Fake session matching aiohttp's contract: `session.get()` returns an async
  context manager whose `__aenter__` yields a response with `.status` and
  `await .json()` → `{"code":"0","data":[...]}` (OKX history-candles format:
  `[ts,o,h,l,c,vol,volCcy,volCcyQuote,confirm]`, descending).

## LOGIC
1. Insert a PENDING gap `[start_ts, end_ts]`.
2. Call `repair_gap(db, fake_session, gap_id, inst, start_ts, end_ts)`.
3. Page 1 returns the two gap candles; page 2 returns `[]` to terminate the loop.
4. Assert: both candles exist in canonical, gap → RESOLVED, no stale live rows remain.

## OUTPUTS
Deterministic PASS/FAIL for the repair subsystem.

## TRUTH CONDITIONS
- The fake session must honor `after` pagination semantics (loop termination).
- `session.get()` must be a regular method returning an async CM (aiohttp contract) — an `async def get` returning a coroutine triggers "coroutine never awaited".

## FAILURE MODES
- Test hitting real network (flakey; forbidden here).
- Fake session that never terminates the while loop.

## TEST
`tests/test_truth_boundaries.py::test_repair_gap_backfills_and_marks_resolved`

## FILES
- `tests/test_truth_boundaries.py` (FakeResponse / FakeResponseCM / FakeSession)
