"""
Data freshness / staleness truth for the OKX collector.

REPAIR 1 (Mission: OKX COLLECTOR TRUTH):
The collector must NOT report "database truth is intact" as if that implies the
data is CURRENT. Historical integrity and currency are different dimensions.

This module classifies freshness from DB evidence only (read-only), so it can
run against a live or stopped collector without side effects.

States:
  FRESH     — latest finalized candle is current (<= FRESH_MAX_AGE_S)
  DEGRADED  — collection has stalled briefly (<= DEGRADED_MAX_AGE_S)
  STALE     — collection has stalled for a while (<= STALE_MAX_AGE_S)
  DEAD      — latest finalized candle is old (> STALE_MAX_AGE_S)
  UNKNOWN   — no finalized candle data exists, or cannot be determined

Evidence fields (all labeled as evidence, never overclaimed):
  latest_finalized_ts      — MAX(ts) in ohlcv_1m (canonical finalized candles)
  latest_ws_message_time   — proxy: MAX(written_at_ms) across canonical/live/state rows
  latest_rest_repair_time  — proxy: MAX(updated_at_ms) of RESOLVED gaps
  collector_running_state  — EVIDENCE_ACTIVE / EVIDENCE_STALE / UNKNOWN (write-evidence based)
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import time
from dataclasses import dataclass, asdict
from typing import Optional

# ---------------------------------------------------------------------------
# Centralized, configurable thresholds (seconds). ONE place, no scattered
# magic numbers. Sensible for a 1-minute BTC-USDT-SWAP collector.
#
# AGE SEMANTICS (verified): age = current_utc_ms - MAX(ts) in ohlcv_1m, where
# ts is the CANDLE OPEN timestamp (OKX 1m candle ts = bar open time). A healthy
# finalized 1m candle therefore sits ~60-120s behind wall clock (open at T,
# closes at T+60s, confirmed candle arrives at close). 180s gives sensible
# grace. Market information 15+ minutes behind must NOT be presented as usable
# current participation information.
# ---------------------------------------------------------------------------
FRESH_MAX_AGE_S = 180          # 3 min — healthy operating collector
DEGRADED_MAX_AGE_S = 300       # 5 min — brief stall, still near-real-time
STALE_MAX_AGE_S = 900          # 15 min — information too old for participation
RUNNING_EVIDENCE_MAX_AGE_S = 600  # 10 min of write evidence => likely collecting

FRESH = "FRESH"
DEGRADED = "DEGRADED"
STALE = "STALE"
DEAD = "DEAD"
UNKNOWN = "UNKNOWN"

EVIDENCE_ACTIVE = "EVIDENCE_ACTIVE"
EVIDENCE_STALE = "EVIDENCE_STALE"


@dataclass
class FreshnessReport:
    db_path: str
    current_utc: str
    current_utc_ms: int
    total_canonical_rows: int
    latest_finalized_ts: Optional[int]
    latest_finalized_utc: Optional[str]
    latest_finalized_age_s: Optional[int]
    latest_ws_message_time_ms: Optional[int]
    latest_ws_message_time_utc: Optional[str]
    latest_rest_repair_time_ms: Optional[int]
    latest_rest_repair_time_utc: Optional[str]
    collector_running_state: str
    freshness_state: str
    note: str = ""


def _fmt_utc(ts_ms: Optional[int]) -> Optional[str]:
    if ts_ms is None:
        return None
    try:
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts_ms / 1000.0))
    except Exception:
        return None


def classify_freshness(latest_ts_ms: Optional[int], now_ms: Optional[int] = None) -> str:
    """Classify freshness from the age of the latest finalized candle."""
    if latest_ts_ms is None:
        return UNKNOWN
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    age_s = max(0, (now_ms - latest_ts_ms) // 1000)
    if age_s <= FRESH_MAX_AGE_S:
        return FRESH
    if age_s <= DEGRADED_MAX_AGE_S:
        return DEGRADED
    if age_s <= STALE_MAX_AGE_S:
        return STALE
    return DEAD


def _ro_connect(db_path: str) -> sqlite3.Connection:
    """Read-only SQLite connection (URI mode). Raises on missing file."""
    if not os.path.exists(db_path):
        raise FileNotFoundError(f"Database not found: {db_path}")
    uri = f"file:{os.path.abspath(db_path)}?mode=ro"
    return sqlite3.connect(uri, uri=True, timeout=5.0)


def freshness_report(db_path: str, now_ms: Optional[int] = None) -> FreshnessReport:
    """Build a FreshnessReport from DB evidence. Read-only."""
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    conn = _ro_connect(db_path)
    try:
        cur = conn.cursor()

        # Canonical finalized candles
        cur.execute("SELECT COUNT(*), MAX(ts) FROM ohlcv_1m;")
        total_rows, latest_ts = cur.fetchone()

        # Write evidence proxies
        cur.execute("SELECT MAX(written_at_ms) FROM ohlcv_1m;")
        ws_evidence_canon = cur.fetchone()[0]
        cur.execute("SELECT MAX(written_at_ms) FROM ohlcv_1m_live_updates;")
        ws_evidence_live = cur.fetchone()[0]
        cur.execute("SELECT MAX(updated_at_ms) FROM collector_state;")
        ws_evidence_state = cur.fetchone()[0]

        ws_evidence_values = [v for v in (ws_evidence_canon, ws_evidence_live, ws_evidence_state) if v is not None]
        latest_ws_evidence_ms = max(ws_evidence_values) if ws_evidence_values else None

        # REST repair evidence: last time a gap was resolved
        cur.execute("SELECT MAX(updated_at_ms) FROM missing_data_gaps WHERE status = 'RESOLVED';")
        latest_repair_ms = cur.fetchone()[0]
    finally:
        conn.close()

    state = classify_freshness(latest_ts, now_ms)

    # Running-state evidence: any recent write activity
    running_state = UNKNOWN
    if latest_ws_evidence_ms is not None:
        write_age_s = max(0, (now_ms - latest_ws_evidence_ms) // 1000)
        running_state = EVIDENCE_ACTIVE if write_age_s <= RUNNING_EVIDENCE_MAX_AGE_S else EVIDENCE_STALE

    age_s = None
    if latest_ts is not None:
        age_s = max(0, (now_ms - latest_ts) // 1000)

    note = ""
    if total_rows == 0:
        note = "No finalized candles exist; freshness cannot be assessed from data."

    return FreshnessReport(
        db_path=db_path,
        current_utc=_fmt_utc(now_ms) or "?",
        current_utc_ms=now_ms,
        total_canonical_rows=total_rows or 0,
        latest_finalized_ts=latest_ts,
        latest_finalized_utc=_fmt_utc(latest_ts),
        latest_finalized_age_s=age_s,
        latest_ws_message_time_ms=latest_ws_evidence_ms,
        latest_ws_message_time_utc=_fmt_utc(latest_ws_evidence_ms),
        latest_rest_repair_time_ms=latest_repair_ms,
        latest_rest_repair_time_utc=_fmt_utc(latest_repair_ms),
        collector_running_state=running_state,
        freshness_state=state,
        note=note,
    )


def _print_report(rep: FreshnessReport) -> None:
    print("FRESHNESS REPORT (evidence-based, read-only)")
    print(f"  db path:                    {rep.db_path}")
    print(f"  current UTC:                {rep.current_utc} ({rep.current_utc_ms} ms)")
    print(f"  total finalized rows:       {rep.total_canonical_rows}")
    print(f"  latest finalized candle ts: {rep.latest_finalized_ts} ({rep.latest_finalized_utc})")
    print(f"  latest finalized age:       {rep.latest_finalized_age_s}s")
    print(f"  freshness state:            {rep.freshness_state}")
    print(f"  latest WS write evidence:   {rep.latest_ws_message_time_utc}")
    print(f"  latest REST repair evid.:   {rep.latest_rest_repair_time_utc}")
    print(f"  collector running (evid.):  {rep.collector_running_state}")
    if rep.note:
        print(f"  note:                       {rep.note}")


def main() -> None:
    parser = argparse.ArgumentParser(description="OKX collector freshness/staleness truth (read-only).")
    parser.add_argument("--db", default="data/okx_market_data.db", help="Path to SQLite db")
    parser.add_argument("--json", action="store_true", help="Emit JSON report")
    args = parser.parse_args()
    rep = freshness_report(args.db)
    if args.json:
        print(json.dumps(asdict(rep), indent=2))
    else:
        _print_report(rep)


if __name__ == "__main__":
    main()
