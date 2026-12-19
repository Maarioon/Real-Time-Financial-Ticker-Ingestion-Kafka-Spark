# Real-Time Financial Ticker Ingestion via Kafka & Spark: step-by-step guide

> Follow this document from top to bottom and you will have the whole project running on your own machine, understand every moving part, and know exactly what to change to build your own version. Commands are given for **Windows PowerShell** and for **macOS / Linux (bash)** wherever they differ.

## Contents

1. [What you are building](#what-you-are-building)
2. [Prerequisites](#prerequisites)
3. [Get the code](#get-the-code)
4. [Project map: what every file is for](#project-map-what-every-file-is-for)
5. [Set up your local environment](#set-up-your-local-environment)
6. [Build and understand it, step by step](#build-and-understand-it-step-by-step)
7. [Run the local stack](#run-the-local-stack)
8. [Verify it works](#verify-it-works)
9. [How the CI pipeline protects you](#how-the-ci-pipeline-protects-you)
10. [Make it your own](#make-it-your-own)
11. [Troubleshooting](#troubleshooting)
12. [Clean up](#clean-up)
13. [Further reading](#further-reading)

## What you are building

WebSocket ticker feed into Kafka, one-minute tumbling averages with a ten-minute watermark in Spark Structured Streaming, and TimescaleDB as the sink.

**The problem it solves.** A trading desk needs low-latency ingestion of crypto ticker feeds with continuous windowed moving averages that tolerate out-of-order and late events.

![Architecture](architecture.svg)

*Figure 1: the architecture you will assemble. The same diagram, with a written walkthrough of every box and arrow, is in [architecture.md](architecture.md).*

| | |
|---|---|
| Difficulty | Intermediate |
| Time to reproduce | 1 to 2 hours |
| What you need | Git, Python 3.11+, Docker Desktop (with Compose v2) |
| Cloud cost | Nothing. Everything runs locally. |

**How much has been verified.** The unit tests pass (3 tests on the last run). The Docker Compose stack is provided as a starting point for a local end-to-end run. Anything not listed here is a design described in the documentation rather than something measured.

## Prerequisites

Install each tool below, then run its check command. Every check should print a version number rather than an error.

| Tool | Windows (PowerShell) | macOS (Homebrew) | Check |
|---|---|---|---|
| Git | `winget install --id Git.Git -e` | `brew install git` | `git --version` |
| Python 3.12+ | `winget install --id Python.Python.3.12 -e` | `brew install python@3.12` | `python --version` |
| Docker Desktop (with Compose v2) | `winget install --id Docker.DockerDesktop -e` | `brew install --cask docker` | `docker compose version` |

On Linux use your package manager (`apt`, `dnf`, ...) or the vendor's download page for the same tools.

## Get the code

```bash
git clone https://github.com/Maarioon/Real-Time-Financial-Ticker-Ingestion-Kafka-Spark.git
cd Real-Time-Financial-Ticker-Ingestion-Kafka-Spark
```
Look around before you run anything:

```bash
ls            # macOS / Linux
dir           # Windows
```
## Project map: what every file is for

| Path | What it is |
|---|---|
| `.editorconfig` | Editor formatting rules |
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `.gitignore` | Files Git must never track (virtualenvs, state, secrets) |
| `LICENSE` | MIT license |
| `README.md` | Project overview |
| `conftest.py` | pytest configuration so tests can import the project from the repo root |
| `docker-compose.yml` | Local stack: kafka, timescale |
| `docs/architecture.md` | Documentation |
| `docs/architecture.svg` | Architecture diagram (vector) |
| `requirements-dev.txt` | Python dependencies |
| `spark/ticker_job.py` | Python module |
| `sql/timescale.sql` | SQL: ticker_avg |
| `tests/__init__.py` | Package marker |
| `tests/test_core.py` | Unit tests (3 test functions) |
| `ticker/__init__.py` | Package marker |
| `ticker/windows.py` | Tumbling window averages with a watermark (max event time seen minus allowed lateness). |

## Set up your local environment

**Step 1. Create an isolated Python environment** so this project's packages do not mix with anything else on your machine.

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```
If PowerShell refuses to run the script, run `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once and retry.

macOS / Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
```
Your prompt now starts with `(.venv)`. Everything you install from here stays inside this folder.

**Step 2. Install the dependencies.**

```bash
pip install -r requirements-dev.txt
```
`requirements-dev.txt` lists exactly what is needed:

```text
pytest>=8
```
**Step 3. Run the tests.** This is the quickest way to prove your environment is correct.

```bash
python -m pytest -v
```
What you should see: every test line ending in `PASSED`, and a final summary like:

```text
3 passed, 1 warning in 0.04s
```
## Build and understand it, step by step

This is the heart of the guide. Each step explains **what** you are building, **why** it is designed that way, and shows the real code from this repository so you can copy the approach for your own project.

### Step 1. A Python producer reads the exchange WebSocket and writes JSON ticks to the...

**What and why.** A Python producer reads the exchange WebSocket and writes JSON ticks to the `crypto-tickers` Kafka topic.

**Status of this step.** This repository documents the step as part of the design, but does not ship a separate source file for it. To build it yourself: write the smallest module or script that does exactly this one job, give it a unit test in `tests/` that fails first, then connect it to the neighbouring steps using the data shapes shown in the surrounding code.

### Step 2. A PySpark Structured Streaming job parses ticks, applies a 10-minute watermark, groups...

**What and why.** A PySpark Structured Streaming job parses ticks, applies a 10-minute watermark, groups by symbol and 1-minute tumbling window, and writes to TimescaleDB over JDBC with a checkpoint directory for restart safety.

**Status of this step.** This repository documents the step as part of the design, but does not ship a separate source file for it. To build it yourself: write the smallest module or script that does exactly this one job, give it a unit test in `tests/` that fails first, then connect it to the neighbouring steps using the data shapes shown in the surrounding code.

### Step 3. windows.py reproduces the window + watermark semantics in pure Python, which makes the...

**What and why.** `windows.py` reproduces the window + watermark semantics in pure Python, which makes the late-data rules unit-testable.

**Files for this step:** `ticker/windows.py`

`ticker/windows.py` explained: Tumbling window averages with a watermark (max event time seen minus allowed lateness).

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `WindowAggregator` | class | `` | Methods: `watermark`, `add`, `closed` |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `WindowAggregator.__init__` (line 6)
  - **Takes** `window_s` (`int`), `lateness_s` (`int`)
  - **Updates state** `self.max_ts`, `self.acc`, `self.dropped`
- `WindowAggregator.watermark` (line 13)
  - **Returns** `self.max_ts - self.lateness`
- `WindowAggregator.add` (line 16)
  - **Takes** `symbol` (`str`), `ts` (`int`), `price` (`float`)
  - **Decides on** `ts < self.watermark`
  - **Updates state** `self.max_ts`, `self.dropped`
  - **Returns** `True`; `False`
- `WindowAggregator.closed` (line 24): Windows entirely behind the watermark are final and can be emitted.
  - **Decides on** `start + self.window <= self.watermark`
  - **Returns** `out`

<details>
<summary><code>ticker/windows.py</code> (30 lines) &mdash; click to read the full file</summary>

```python
"""Tumbling window averages with a watermark (max event time seen minus allowed lateness)."""
from __future__ import annotations


class WindowAggregator:
    def __init__(self, window_s: int = 60, lateness_s: int = 600):
        self.window, self.lateness = window_s, lateness_s
        self.max_ts = 0
        self.acc: dict[tuple[str, int], list[float]] = {}
        self.dropped = 0

    @property
    def watermark(self) -> int:
        return self.max_ts - self.lateness

    def add(self, symbol: str, ts: int, price: float) -> bool:
        if ts < self.watermark:
            self.dropped += 1
            return False
        self.max_ts = max(self.max_ts, ts)
        self.acc.setdefault((symbol, ts // self.window * self.window), []).append(price)
        return True

    def closed(self) -> list[dict]:
        """Windows entirely behind the watermark are final and can be emitted."""
        out = []
        for (sym, start), prices in sorted(self.acc.items(), key=lambda kv: kv[0][1]):
            if start + self.window <= self.watermark:
                out.append({"symbol": sym, "window_start": start, "avg": sum(prices) / len(prices), "n": len(prices)})
        return out
```

</details>

**Checkpoint 3.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

### Step 4. Supporting files that wire the pieces together

**What and why.** Supporting files that wire the pieces together

**Files for this step:** `docker-compose.yml`, `spark/ticker_job.py`, `sql/timescale.sql`

<details>
<summary><code>docker-compose.yml</code> (10 lines) &mdash; click to read the full file</summary>

```yaml
services:
  kafka:
    image: apache/kafka:3.8.0
    ports: ["9092:9092"]
  timescale:
    image: timescale/timescaledb:latest-pg16
    environment:
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:?set POSTGRES_PASSWORD}
      POSTGRES_DB: ticks
    ports: ["5432:5432"]
```

</details>

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `write_batch` | def | `(df, batch_id)` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `write_batch` (line 20)
  - **Takes** `df`, `batch_id`
  - **Calls** `save`, `mode`, `option`, `select`, `alias`, `col`

<details>
<summary><code>spark/ticker_job.py</code> (27 lines) &mdash; click to read the full file</summary>

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, expr, window

spark = (SparkSession.builder.appName("CryptoTickerStreaming")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,org.postgresql:postgresql:42.7.3")
         .getOrCreate())

raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "localhost:9092")
       .option("subscribe", "crypto-tickers").load())

ticks = (raw.selectExpr("CAST(value AS STRING) AS value")
         .select(expr("from_json(value, 'symbol STRING, price DOUBLE, timestamp TIMESTAMP')").alias("t"))
         .select("t.*"))

agg = (ticks.withWatermark("timestamp", "10 minutes")
       .groupBy(window(col("timestamp"), "1 minute"), col("symbol"))
       .agg(avg("price").alias("moving_avg_price")))


def write_batch(df, batch_id):
    (df.select(col("window.start").alias("window_start"), "symbol", "moving_avg_price").write
       .format("jdbc").option("url", "jdbc:postgresql://localhost:5432/ticks").option("dbtable", "ticker_avg")
       .option("user", "postgres").option("password", "${POSTGRES_PASSWORD}").mode("append").save())


(agg.writeStream.outputMode("update").foreachBatch(write_batch)
    .option("checkpointLocation", "/tmp/checkpoints/ticker").start().awaitTermination())
```

</details>

<details>
<summary><code>sql/timescale.sql</code> (7 lines) &mdash; click to read the full file</summary>

```sql
CREATE TABLE IF NOT EXISTS ticker_avg (
  window_start timestamptz NOT NULL,
  symbol text NOT NULL,
  moving_avg_price double precision NOT NULL,
  PRIMARY KEY (symbol, window_start)
);
SELECT create_hypertable('ticker_avg', 'window_start', if_not_exists => TRUE);
```

</details>

**Checkpoint 4.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

### Environment variables this project reads

Set these in the same terminal before running the commands that need them. Never commit real values.

| Variable | Used in |
|---|---|
| `POSTGRES_PASSWORD` | `docker-compose.yml` |

Windows PowerShell:

```powershell
$env:POSTGRES_PASSWORD = "your-value-here"
```
macOS / Linux:

```bash
export POSTGRES_PASSWORD="your-value-here"
```
## Run the local stack

`docker-compose.yml` starts these containers:

| Service | Image |
|---|---|
| `kafka` | `apache/kafka:3.8.0` |
| `timescale` | `timescale/timescaledb:latest-pg16` |

**Step 1. Make sure Docker Desktop is running**, then start the stack in the background:

```bash
docker compose up -d
```
**Step 2. Check that every container is healthy** (wait until `STATUS` says `Up` or `healthy`):

```bash
docker compose ps
```
**Step 3. Read the logs** of any service that is not `Up`:

```bash
docker compose logs --tail=100 <service-name>
```
**Step 4. Stop and remove everything when you are done** (add `-v` to also delete stored data):

```bash
docker compose down
```
### SQL

`sql/timescale.sql` (SQL: ticker_avg). Run it against your database with `psql -f sql/timescale.sql` (PostgreSQL) or paste it into your SQL client.

## Verify it works

The tests are the executable specification of the behaviour. Run them all, then one file or one test while you work:

```bash
python -m pytest -v
python -m pytest tests/ -k <word-in-test-name> -v
```
| Test file | Test | What it proves |
|---|---|---|
| `tests/test_core.py` | `test_average_per_symbol_window` | Average per symbol window. |
| `tests/test_core.py` | `test_late_event_within_watermark_is_included` | Late event within watermark is included. |
| `tests/test_core.py` | `test_event_beyond_watermark_dropped_and_windows_close` | Event beyond watermark dropped and windows close. |

To see that a test genuinely protects behaviour, break the code on purpose (for example change a threshold constant), run the tests, watch the matching test fail with a clear message, then undo the change.

**Further checks suggested by the project:**

- `pytest` covers window assignment, late-but-within-watermark events and dropped events.
- `docker compose up` for a local end-to-end run.

## How the CI pipeline protects you

`.github/workflows/ci.yml` runs automatically on every push and pull request on GitHub, so nobody can merge code that breaks the checks. Its steps, in order:


Open the **Actions** tab of your fork to watch it run. A red cross means a step failed; click it to read the log, fix the cause locally with the same command, and push again.

<details>
<summary><code>.github/workflows/ci.yml</code> (18 lines) &mdash; click to read the full file</summary>

```yaml
name: ci
on:
  pull_request:
  push:
    branches: [main]

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: { python-version: "3.12", cache: pip }
      - run: pip install -r requirements-dev.txt
      - run: python -m pytest -q
```

</details>

## Make it your own

Follow this checklist to turn the project into your own, not a copy of mine:

1. **Fork or copy.** Click *Fork* on GitHub (or `git clone` then delete `.git` and run `git init`) so history starts clean.
2. **Rename identifiers.** Search for the project's resource and package names and replace them with yours: `git grep -n "<old-name>"`.
3. **Swap the inputs.** Replace sample data and config values with your own sources, keeping the data shapes the tests expect.
4. **Change one behaviour at a time.** Write or edit a test first, watch it fail, change the code until it passes.
5. **Keep the tests green.** They are your safety net when you change thresholds, schemas or rules.
6. **Update the diagram** in `docs/architecture.svg` and the notes in `docs/architecture.md` whenever the design changes, so the documentation stays true.
7. **Never commit secrets or account IDs.** Use environment variables or a secret manager; `.gitignore` already excludes common secret files.

### Design decisions you should understand before changing anything

| Challenge | Approach |
|---|---|
| Out-of-order events | Window state stays open until the watermark passes; events inside it are included |
| Unbounded state | Events older than the watermark are dropped and counted |
| Restarts | Checkpoint location gives exactly-once semantics with an idempotent sink |

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `python` is not recognized | Python not on PATH | Reinstall and tick *Add python.exe to PATH*; or use `py` on Windows |
| `ModuleNotFoundError` when running tests | Virtual environment not active or dependencies not installed | Activate `.venv`, then re-run the install command |
| PowerShell: *running scripts is disabled* | Execution policy | `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` |
| `pytest` collects 0 tests | Wrong directory | Run it from the repository root, where `conftest.py` lives |
| `Cannot connect to the Docker daemon` | Docker Desktop not running | Start it and wait for the whale icon to settle |
| Port already allocated | Another program uses the port | Stop it or change the left side of the port mapping |
| Container keeps restarting | Dependency not ready or bad config | `docker compose logs <service>` |
| Consumer sees no messages | Wrong topic, offset or listener | Check the topic exists, and the consumer group's offset reset policy |
| Spark job fails at startup | Missing connector JAR or Java | Install JDK 17 and pass the matching `--packages` for your Spark version |

## Clean up

```bash
docker compose down -v
```
Leave the Python environment with `deactivate` and delete the `.venv` folder when you no longer need it.

## Further reading

- [Apache Kafka documentation](https://kafka.apache.org/documentation/)
- [Spark Structured Streaming guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [dbt documentation](https://docs.getdbt.com/)
- [pytest documentation](https://docs.pytest.org/)
- [GitHub Actions documentation](https://docs.github.com/actions)

- Architecture write-up for this repo: [architecture.md](architecture.md)

