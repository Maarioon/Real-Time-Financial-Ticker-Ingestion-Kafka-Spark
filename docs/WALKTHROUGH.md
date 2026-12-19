# Hands-on walkthrough: streaming price ticks through Kafka and Spark into TimescaleDB

Price ticks arrive continuously and not always in order. To show "average price per minute per symbol" you must decide **when a minute is finished** (events can arrive late), and what to do with ticks that arrive too late. That idea is **windowing with a watermark**. This project implements the logic in plain Python (`ticker/windows.py`) so you can understand and test it, then shows the same logic in a PySpark Structured Streaming job (`spark/ticker_job.py`) that reads Kafka and writes to TimescaleDB (PostgreSQL for time series).

Time: about 90 minutes. Python 3.11+ for the logic. Docker Desktop for Kafka and TimescaleDB. PySpark and Java for the streaming job (optional; heavy).

---

## The flow

```
exchange/feed -> Kafka topic "crypto-tickers"  {symbol, price, timestamp}
Spark Structured Streaming: 1-minute tumbling windows per symbol, watermark 10 minutes
  -> average price per (window, symbol) -> JDBC -> TimescaleDB table ticker_avg
```

---

## Step 1. Tests of the window logic

```powershell
git clone https://github.com/Maarioon/Real-Time-Financial-Ticker-Ingestion-Kafka-Spark.git
cd Real-Time-Financial-Ticker-Ingestion-Kafka-Spark
python -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
pytest -q
```

## Step 2. Tumbling windows and the watermark (`ticker/windows.py`)

`WindowAggregator(window_s=60, lateness_s=600)`:

- A **tumbling window** is a fixed, non-overlapping slice of time: here, 60 seconds. A tick at time `ts` belongs to the window starting at `ts // 60 * 60`.
- The **watermark** is `max event time seen - allowed lateness` (here 10 minutes). It says "I do not expect anything older than this any more".
- `add(symbol, ts, price)` accepts a tick if `ts >= watermark`, otherwise counts it in `dropped` and returns `False`.
- `closed()` returns windows that lie **entirely behind the watermark**: they are final, safe to emit.

Real runs:

```text
ticks (BTC, t=0, 10), (30, 20), (70, 100)
  -> {('BTC', 0): [10, 20], ('BTC', 60): [100]}         two windows: [0,60) and [60,120)

tick at t=1000, then a tick at t=700 (5 minutes late, watermark = 1000 - 600 = 400)
  -> accepted: True, windows {('BTC', 960): [5], ('BTC', 660): [7]}   late but inside the watermark

tick at t=0, tick at t=2000, then a tick at t=100 (watermark is now 1400)
  -> accepted: False, dropped: 1
     closed() -> [{'symbol': 'BTC', 'window_start': 0, 'avg': 1.0, 'n': 1}]
```

The trade-off in one sentence: a **longer allowed lateness** means more complete answers but later results and more state in memory; a **shorter** one means faster results and more dropped ticks. Always count `dropped` and watch it.

Implementation notes. `closed()` does not remove emitted windows, so calling it twice returns the same window again (a real emitter must remember what it has already emitted or delete it from `acc`). And `max_ts` starts at 0, so the very first tick sets the watermark; that matches Spark, which also advances the watermark from observed data.

## Step 3. Start Kafka and TimescaleDB (`docker-compose.yml`)

The compose file runs `apache/kafka:3.8.0` on port 9092 and `timescale/timescaledb:latest-pg16` on 5432 with database `ticks`. The database password comes from the environment and the file **refuses to start without it**:

```powershell
$env:POSTGRES_PASSWORD = "choose-a-local-password"
docker compose up -d
docker compose ps
```

(Use any value for a local lab; never commit it.) Create the table with the SQL in `sql/timescale.sql`:

```powershell
docker compose exec -T timescale psql -U postgres -d ticks -f - < sql/timescale.sql
```

(In PowerShell redirection with `<` is not supported; use `Get-Content sql/timescale.sql | docker compose exec -T timescale psql -U postgres -d ticks`.) The SQL creates `ticker_avg (window_start, symbol, moving_avg_price)` with primary key `(symbol, window_start)` and turns it into a Timescale **hypertable** partitioned by time, so recent-data queries and retention are fast.

## Step 4. Produce some ticks

Create the topic and send JSON ticks:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic crypto-tickers --bootstrap-server localhost:9092
'{"symbol":"BTC","price":42000.5,"timestamp":"2026-12-01T10:00:05Z"}' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --topic crypto-tickers --bootstrap-server localhost:9092
```

## Step 5. The Spark job (`spark/ticker_job.py`)

Read the file in four parts:

1. **Source**: `readStream.format("kafka")` on `localhost:9092`, topic `crypto-tickers`.
2. **Parse**: cast the value to string and `from_json` it into `symbol STRING, price DOUBLE, timestamp TIMESTAMP`.
3. **Aggregate**: `withWatermark("timestamp", "10 minutes")`, group by a 1-minute `window` and `symbol`, average the price. These are exactly the `WindowAggregator` rules above.
4. **Sink**: `foreachBatch(write_batch)` writes each micro-batch to the `ticker_avg` table over JDBC (append mode), with a checkpoint directory so the job can restart where it left off.

I corrected one defect while writing this guide: the job passed the literal text `"${POSTGRES_PASSWORD}"` as the database password (nothing expands that inside Python), so the JDBC write would have failed authentication. It now reads `os.environ["POSTGRES_PASSWORD"]`, so set the variable in the shell that starts Spark.

Two more things to know. `outputMode("update")` with `foreachBatch` plus `mode("append")` can write the **same window several times** as it updates, and the primary key `(symbol, window_start)` would reject the second insert; for a clean result use an upsert (`INSERT ... ON CONFLICT (symbol, window_start) DO UPDATE`) in `write_batch`, or emit only final windows with `outputMode("append")`. Also, Spark needs Java and the Kafka and PostgreSQL JDBC packages (configured in `spark.jars.packages`, downloaded on first run, so allow time and internet).

Run it (needs `pip install pyspark`, Java 11 or 17):

```powershell
$env:POSTGRES_PASSWORD = "choose-a-local-password"
python spark/ticker_job.py
```

Then query: `SELECT * FROM ticker_avg ORDER BY window_start DESC LIMIT 10;`

## Exercises

1. Make `closed()` drop the windows it returns (or add `emit_closed()`), and test that a window is emitted once.
2. Add `min`, `max` and `n` (tick count) to the aggregate, in Python and Spark.
3. Change the Spark sink to an upsert and re-send the same tick to prove idempotency.
4. Add a Spark `dropDuplicates(["symbol","timestamp"])` before the aggregation.
5. Chart `ticker_avg` in Grafana with the Timescale data source.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `docker compose` error about POSTGRES_PASSWORD | Variable not set | Set it before `up` |
| Spark cannot download packages | No internet or proxy | Allow Maven access, or pre-download the jars |
| JDBC authentication failed | Password variable missing | Set `POSTGRES_PASSWORD` in the Spark shell |
| Duplicate key errors | Append mode with update output | Use an upsert, or append output mode |
| Window never emits | Watermark does not advance without new data | Keep sending ticks; the watermark follows event time |

## Clean up

```powershell
docker compose down -v
```
