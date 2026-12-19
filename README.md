# Real-Time Financial Ticker Ingestion via Kafka & Spark

WebSocket ticker feed into Kafka, one-minute tumbling averages with a ten-minute watermark in Spark Structured Streaming, and TimescaleDB as the sink.

![Architecture](docs/architecture.svg)

## Problem

A trading desk needs low-latency ingestion of crypto ticker feeds with continuous windowed moving averages that tolerate out-of-order and late events.

## Architecture

- A Python producer reads the exchange WebSocket and writes JSON ticks to the `crypto-tickers` Kafka topic.
- A PySpark Structured Streaming job parses ticks, applies a 10-minute watermark, groups by symbol and 1-minute tumbling window, and writes to TimescaleDB over JDBC with a checkpoint directory for restart safety.
- `windows.py` reproduces the window + watermark semantics in pure Python, which makes the late-data rules unit-testable.

| Component | Role |
|---|---|
| `ticker/windows.py` | Tumbling window average with watermark and late-event dropping |
| `spark/ticker_job.py` | PySpark Structured Streaming job |
| `docker-compose.yml` | Kafka (KRaft) and TimescaleDB for local runs |
| `sql/timescale.sql` | Hypertable DDL |

## Operational challenges and how this design handles them

| Challenge | Approach |
|---|---|
| Out-of-order events | Window state stays open until the watermark passes; events inside it are included |
| Unbounded state | Events older than the watermark are dropped and counted |
| Restarts | Checkpoint location gives exactly-once semantics with an idempotent sink |

## Getting started

```bash
pip install -r requirements-dev.txt && python -m pytest
```

## How to prove it works

- `pytest` covers window assignment, late-but-within-watermark events and dropped events.
- `docker compose up` for a local end-to-end run.

## Layout

```
src dirs   ticker
other       docker-compose.yml, spark, sql
tests/      unit tests
```

## License

MIT
