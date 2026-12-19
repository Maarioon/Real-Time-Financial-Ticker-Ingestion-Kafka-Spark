# Real-Time Financial Ticker Ingestion via Kafka & Spark

> **New here? Start with the [step-by-step guide](docs/STEP-BY-STEP.md)** and the **[hands-on walkthrough](docs/WALKTHROUGH.md).** The guide walks through prerequisites, setup, building each component, deploying, verifying, troubleshooting and adapting the project to your own.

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

Full detail, with Windows and macOS/Linux commands, expected output and troubleshooting, is in the [step-by-step guide](docs/STEP-BY-STEP.md). The short version:

1. Install Git and Python 3.11+ (add Docker Desktop and Terraform if the guide's prerequisites list them).
2. Clone and enter the repo: `git clone https://github.com/Maarioon/Real-Time-Financial-Ticker-Ingestion-Kafka-Spark.git` then `cd` into it.
3. Create and activate a virtual environment: `python -m venv .venv` then `.\.venv\Scripts\Activate.ps1` (Windows) or `source .venv/bin/activate` (macOS/Linux).
4. Install and test:

```bash
pip install -r requirements-dev.txt && python -m pytest
```

5. Continue with *Build and understand it, step by step* in the guide to run the stack, deploy and adapt it.

## How to prove it works

- `pytest` covers window assignment, late-but-within-watermark events and dropped events.
- `docker compose up` for a local end-to-end run.

## Layout

Every tracked file and what it is for (the step-by-step guide explains each one in depth):

| Path | What it is |
|---|---|
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `README.md` | Project overview |
| `conftest.py` | pytest configuration so tests can import the project from the repo root |
| `docker-compose.yml` | Local stack: kafka, timescale |
| `docs/architecture.md` | Documentation |
| `requirements-dev.txt` | Python dependencies |
| `spark/ticker_job.py` | Python module |
| `sql/timescale.sql` | SQL: ticker_avg |
| `tests/test_core.py` | Unit tests (3 test functions) |
| `ticker/windows.py` | Tumbling window averages with a watermark (max event time seen minus allowed lateness). |

## License

MIT
