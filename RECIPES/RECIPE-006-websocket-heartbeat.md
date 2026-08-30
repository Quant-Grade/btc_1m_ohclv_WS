# RECIPE 006 — WebSocket App-Level Heartbeat

## RECIPE NAME
OKX app-level ping/pong heartbeat in the collector receive loop

## PURPOSE
Keep the OKX WebSocket connection honest without a supervisor. OKX expects
activity; a silent-but-open connection can die unnoticed. The heartbeat:
- sends client `ping` when no inbound message arrives within a safe interval BELOW 30s
- expects string `pong` within the allowed window
- answers server `ping` with `pong` (documented OKX both-direction heartbeat)
- on missing pong raises ConnectionError → the EXISTING reconnect architecture handles recovery
- any market data resets the inactivity timer (no unnecessary pings on a healthy feed)

## INPUTS
- `src/okx_collector/collector.py` → `CollectorEngine._receive_loop`
- Constants: `HEARTBEAT_INTERVAL_S = 25.0`, `PONG_TIMEOUT_S = 10.0`
- websockets library `ws.recv()` / `ws.send()`

## LOGIC
1. Loop: `await asyncio.wait_for(ws.recv(), timeout=HEARTBEAT_INTERVAL_S)`.
2. On `asyncio.TimeoutError` (inactivity): send `"ping"`, then `wait_for(recv(), PONG_TIMEOUT_S)`.
   - `pong` received → log healthy, continue.
   - timeout → `raise ConnectionError("Heartbeat: pong not received...")` → run() catches → backoff → reconnect.
   - non-pong message (market data) during the pong window → treat as activity, process, continue.
3. Inbound `"ping"` (server heartbeat) → send `"pong"`, continue.
4. Inbound `"pong"` → continue (no processing).
5. Everything else → `process_message`.

## OUTPUTS
- Stable connection with heartbeat; `Heartbeat:` INFO log lines for ping/pong events.
- ConnectionError on dead heartbeat → existing reconnect.

## TRUTH CONDITIONS
- Interval must be BELOW 30s (25s chosen). Pong window 10s is the "allowed interval".
- Market data must reset the inactivity timer (it does — any received message restarts the wait_for).
- No new supervisor; the smallest change is the receive loop itself.

## FAILURE MODES
- Sending pings while data flows (wasteful) — prevented: recv timeout only fires after 25s of silence.
- Deadlocking on recv with no timeout — prevented by wait_for.
- Treating server `ping` as a JSON message (old behavior silently ignored it) — now answered with pong.

## TEST
`tests/test_heartbeat.py` (6 tests): no-unnecessary-ping, inactivity→ping, pong restores health,
missing pong → ConnectionError, server ping answered, run()-level reconnect+resume.

## FILES
- `src/okx_collector/collector.py` (`_receive_loop` + constants)
- `tests/test_heartbeat.py`
