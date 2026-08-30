# OKX BTC 1-Minute OHLCV Collector

## What it is

This repository contains a truth-oriented collector for OKX `BTC-USDT-SWAP` one-minute OHLCV candles. It consumes OKX's business WebSocket candle channel, separates temporary live updates from finalized canonical candles, repairs historical gaps through public OKX REST market data, reports freshness independently from historical integrity, and stores state in SQLite.

The repository name intentionally retains the operator-selected `ohclv` spelling. Candle fields and implementation behavior are OHLCV.

## Key behavior

- live `candle1m` WebSocket collection from `wss://ws.okx.com:8443/ws/v5/business`
- finalized (`confirm=1`) canonical candle storage
- temporary unfinalized live-candle state and cleanup on finalization
- public OKX REST historical gap repair and validation
- explicit `FRESH`, `DEGRADED`, `STALE`, `DEAD`, and `UNKNOWN` freshness classification
- OKX application-level ping/pong heartbeat and bounded reconnect backoff
- SQLite schema, integrity verification, and adversarial tests
- operator recipes under `RECIPES/`

## Truth principle

Historical integrity and current freshness are separate facts. A database can pass structural, sequence, and OHLC checks while the latest candle is stale. The verifier therefore reports historical integrity and freshness separately and must not represent a structurally valid historical database as current market data.

## Quick start

From WSL in the restored repository:

```bash
python3.14 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python main.py
```

The collector creates/uses `data/okx_market_data.db` relative to the repository root. Stop it with `Ctrl+C`.

## Test

```bash
.venv/bin/python -m pytest tests/ -q
```

Verify an existing operational database without running repair:

```bash
.venv/bin/python -m src.okx_collector.verify_db --db data/okx_market_data.db
```

## Data

Operational SQLite databases and their WAL/SHM files, Parquet history, logs, backup CSVs, caches, virtual environments, and temporary outputs are intentionally excluded from Git. The tracked `data/.gitkeep` preserves the expected directory. Restoring this repository restores the proven software baseline and operating knowledge, not a frozen copy of mutable local market data.
