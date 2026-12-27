# BTC Minute Collector

[Quant-Grade](https://github.com/Quant-Grade)  /  [Field guide](https://github.com/Quant-Grade/Quant-Grade/blob/main/projects/README.md)  /  Live data infrastructure

I built a single-instrument recorder for OKX BTC perpetual candles. It separates in-progress WebSocket updates from the closed minutes a researcher can safely replay.

[**Open the source**](src/okx_collector/verify_db.py) · [Run locally](#check-the-code-locally)

## The last bar can be right and stale

A feed can reconnect with a fresh last price and still have lost the middle of a session. The local history needs an ordered timestamp check as well as a clock check.

![Updates → Confirmation → SQLite → Gap review. Sequence complete. Latest bar old. Report stale data.](docs/decision.svg)

**Public collector and operating recipes.** The examples below can be inspected independently of a live service.

**Check the boundary.** Compare the end of a complete historical interval with the newest record. Passing the historical test says nothing about the age of that newest record.

## Two checks that answer different questions

| Check | What it tells you |
| --- | --- |
| [Historical integrity](src/okx_collector/verify_db.py) | Whether the recorded series passes structural and sequence checks. |
| [Freshness](src/okx_collector/freshness.py) | How old the newest observation is right now. |

Unplug the feed and the last completed day can still pass every integrity check. That is why a stale feed gets its own status. [The freshness recipe](RECIPES/RECIPE-001-freshness-truth.md) walks through the distinction.

![Quant-Grade · BTC Minute Collector · Live update → Final candle → Check coverage](docs/quant-grade.svg)

## Follow the data

The [WebSocket collector](src/okx_collector/collector.py) receives one-minute updates for `BTC-USDT-SWAP`. Confirmed rows enter [SQLite storage](src/okx_collector/db.py). The [repair agent](src/okx_collector/repair_agent.py) handles missing intervals. The [freeze record](FREEZE_RECEIPT_OKX_COLLECTOR_V1.md) documents the historical baseline.

## Check the code locally

The original setup used Python 3.14 under WSL. From the repository root, create an environment and run the tests before starting the live feed.

```sh
python3.14 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python -m pytest tests/ -q
```

Run `.venv/bin/python main.py` to connect to OKX and write local state. Stop with Ctrl+C. To inspect an existing database without requesting repair, run the verifier separately.

```sh
.venv/bin/python -m src.okx_collector.verify_db --db data/okx_market_data.db
```

The checkout contains software and operating notes. Databases, temporary journals and market history stay local. See [the broader collection design](https://github.com/Quant-Grade/Quant-Grade/blob/main/projects/cryptosystems.md) for the later multi-instrument research.

---

CandleForge widens the coverage question to multiple venues. The two projects have separate stores.

**Continue to [CandleForge](https://github.com/Quant-Grade/QG-CandleForge-)** · [All studies](https://github.com/Quant-Grade/Quant-Grade/blob/main/projects/README.md) · [RaveBear](https://github.com/Quant-Grade)
