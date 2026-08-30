import sqlite3
import argparse
import sys

try:
    from .freshness import freshness_report
except Exception:  # pragma: no cover - freshness is additive; verifier still works without it
    freshness_report = None

def verify_db(db_path: str):
    print(f"Starting verification of {db_path}...")
    try:
        conn = sqlite3.connect(db_path)
        cursor = conn.cursor()
    except Exception as e:
        print(f"FAILED to connect to database: {e}")
        sys.exit(1)

    has_errors = False

    # 1. PRAGMA integrity_check
    print("Running PRAGMA integrity_check...")
    cursor.execute("PRAGMA integrity_check;")
    result = cursor.fetchone()[0]
    if result != "ok":
        print(f"FAILED: integrity_check returned {result}")
        has_errors = True
    else:
        print("  PASS")

    # 2. confirm != 1 in canonical table
    print("Checking for confirm != 1 in ohlcv_1m...")
    cursor.execute("SELECT COUNT(*) FROM ohlcv_1m WHERE confirm != 1;")
    count = cursor.fetchone()[0]
    if count > 0:
        print(f"FAILED: Found {count} rows in ohlcv_1m with confirm != 1")
        has_errors = True
    else:
        print("  PASS")

    # 3. timestamp alignment failures
    print("Checking timestamp alignment...")
    cursor.execute("SELECT COUNT(*) FROM ohlcv_1m WHERE ts % 60000 != 0;")
    count = cursor.fetchone()[0]
    if count > 0:
        print(f"FAILED: Found {count} rows with unaligned timestamps")
        has_errors = True
    else:
        print("  PASS")

    # 4. bad OHLC rows
    print("Checking OHLC math logic...")
    cursor.execute("""
        SELECT COUNT(*) FROM ohlcv_1m 
        WHERE high < low OR high < open OR high < close OR low > open OR low > close;
    """)
    count = cursor.fetchone()[0]
    if count > 0:
        print(f"FAILED: Found {count} rows with impossible OHLC math")
        has_errors = True
    else:
        print("  PASS")

    # 5. unresolved gaps count
    print("Checking unresolved gaps...")
    cursor.execute("SELECT COUNT(*) FROM missing_data_gaps WHERE status = 'PENDING';")
    count = cursor.fetchone()[0]
    if count > 0:
        print(f"FAILED: Found {count} unresolved PENDING gaps.")
        has_errors = True
    else:
        print("  PASS")

    # 6. latest canonical candle summary
    print("Fetching latest canonical candle...")
    cursor.execute("SELECT ts, open, high, low, close, volume FROM ohlcv_1m ORDER BY ts DESC LIMIT 1;")
    row = cursor.fetchone()
    if row:
        print(f"  LATEST: ts={row[0]}, O={row[1]}, H={row[2]}, L={row[3]}, C={row[4]}, V={row[5]}")
    else:
        print("  INFO: Table ohlcv_1m is empty.")

    # 7. Freshness (separate dimension from historical integrity)
    # Historical truth and currency are DIFFERENT. The verifier must never
    # claim "database truth is intact" as if that implied current data.
    freshness_state = "UNKNOWN"
    if freshness_report is not None:
        print("\n--- FRESHNESS (currency — separate from historical integrity) ---")
        try:
            rep = freshness_report(db_path)
            freshness_state = rep.freshness_state
            print(f"  current UTC:                 {rep.current_utc} ({rep.current_utc_ms} ms)")
            print(f"  total finalized rows:        {rep.total_canonical_rows}")
            print(f"  latest finalized candle ts:  {rep.latest_finalized_ts} ({rep.latest_finalized_utc})")
            print(f"  latest finalized age:        {rep.latest_finalized_age_s}s")
            print(f"  freshness state:            {rep.freshness_state}")
            print(f"  latest WS write evidence:   {rep.latest_ws_message_time_utc}")
            print(f"  latest REST repair evid.:   {rep.latest_rest_repair_time_utc}")
            print(f"  collector running (evid.):  {rep.collector_running_state}")
            if rep.note:
                print(f"  note:                        {rep.note}")
        except Exception as e:
            print(f"  FAILED to compute freshness: {e}")
    else:
        print("\n--- FRESHNESS (currency) ---")
        print("  freshness module unavailable; freshness UNKNOWN.")

    conn.close()

    if has_errors:
        print("\nVerification FAILED. Database contains corrupted data paths.")
        sys.exit(1)
    else:
        print("\nVerification PASSED. Historical database truth is intact.")
        print(f"Freshness state: {freshness_state} (historical integrity and currency are different dimensions — see freshness section above).")
        sys.exit(0)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default="data/okx_market_data.db", help="Path to SQLite db")
    args = parser.parse_args()
    verify_db(args.db)
