# Real-time E-commerce Streaming Pipeline

[![CI](https://github.com/Ramakrishnachepuri/realtime-ecommerce-streaming-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Ramakrishnachepuri/realtime-ecommerce-streaming-pipeline/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.10%2B-blue)
![Spark](https://img.shields.io/badge/Spark-3.5-orange)
![Kafka](https://img.shields.io/badge/Kafka-3.8%20KRaft-black)
![License](https://img.shields.io/badge/license-MIT-green)

An end-to-end streaming pipeline for e-commerce clickstream and order events:
**Python producer (Faker) → Apache Kafka (KRaft) → PySpark Structured Streaming → PostgreSQL + a parquet data lake.**

The job parses and validates events, quarantines bad records, de-duplicates on `event_id`, handles
late data with watermarks, and keeps three real-time metrics up to date:

- **Revenue per minute**: tumbling 1-minute windows (revenue, orders, units, buyers)
- **Top products**: 5-minute windows of views, cart adds, units sold and revenue per product, ranked in a serving view
- **Cart abandonment**: session windows per user session, flagging sessions that added to cart but never purchased

This is a portfolio / reference project running on synthetic data. Everything runs on a laptop with Docker,
and the business logic is covered by unit tests plus an end-to-end streaming test that needs no Kafka.

---

## Architecture

```mermaid
flowchart LR
    subgraph Source
        P["Python producer<br/>Faker session simulator<br/>(late / duplicate / malformed injection)"]
    end

    subgraph Kafka["Apache Kafka (KRaft, no ZooKeeper)"]
        T[("topic: ecommerce.events<br/>6 partitions, key = session_id")]
    end

    subgraph Spark["Spark Structured Streaming"]
        PARSE["parse_events<br/>from_json + DQ rules"]
        SILVER["valid_events<br/>watermark 10 min<br/>dropDuplicatesWithinWatermark"]
        REV["revenue_per_minute<br/>tumbling 1 min"]
        PROD["product_activity<br/>tumbling 5 min"]
        SESS["cart_sessions<br/>session window, 5 min gap"]
    end

    subgraph Lake["Data lake (parquet)"]
        BR[("bronze/events<br/>all records + dq_errors")]
        SV[("silver/events<br/>valid, de-duplicated")]
    end

    subgraph PG["PostgreSQL"]
        G1[("revenue_per_minute")]
        G2[("product_activity_5m<br/>→ v_top_products_5m")]
        G3[("cart_sessions<br/>→ v_cart_abandonment_hourly")]
        DQ[("dq_batch_metrics")]
    end

    P -- "idempotent producer<br/>acks=all" --> T
    T --> PARSE
    PARSE --> BR
    PARSE -- foreachBatch --> DQ
    PARSE --> SILVER
    SILVER --> SV
    SILVER --> REV -- "upsert (update mode)" --> G1
    SILVER --> PROD -- "upsert (update mode)" --> G2
    SILVER --> SESS -- "upsert (append mode)" --> G3
```

| Streaming query      | Output                         | Output mode  | Delivery guarantee                         |
|----------------------|--------------------------------|--------------|--------------------------------------------|
| `bronze_events`      | `lake/bronze/events` (parquet) | append       | exactly-once (file sink metadata log)      |
| `dq_metrics`         | `dq_batch_metrics`             | foreachBatch | idempotent upsert on `(query, batch_id)`   |
| `silver_events`      | `lake/silver/events` (parquet) | append       | exactly-once (file sink metadata log)      |
| `revenue_per_minute` | `revenue_per_minute`           | update       | idempotent upsert on `window_start`        |
| `product_activity`   | `product_activity_5m`          | update       | idempotent upsert on `(window_start, product_id)` |
| `cart_sessions`      | `cart_sessions`                | append       | idempotent upsert on `(session_id, session_start)` |

## Tech stack

| Layer            | Technology                                                        |
|------------------|-------------------------------------------------------------------|
| Event generation | Python 3, Faker, `confluent-kafka` (idempotent producer)          |
| Messaging        | Apache Kafka 3.8 in KRaft mode (`apache/kafka` image)             |
| Stream processing| Apache Spark 3.5 Structured Streaming (PySpark), RocksDB state store |
| Serving          | PostgreSQL 16 (gold tables + SQL views)                           |
| Lake             | Parquet, bronze/silver layout, partitioned by date                |
| Quality          | Rule set evaluated in both Spark and pure Python, quarantine + per-batch metrics |
| Tooling          | Docker Compose, Makefile, pytest, ruff, GitHub Actions            |

## Repository layout

```
.
├── docker-compose.yml          # Kafka (KRaft) + topic init + Postgres + producer + Spark job
├── docker/
│   ├── producer/Dockerfile
│   └── spark/Dockerfile        # apache/spark:3.5.3 + psycopg2, spark-submit with the Kafka connector
├── sql/
│   ├── 01_schema.sql           # gold tables (portable: also used by SQLite in tests and the demo)
│   └── 02_views_postgres.sql   # top-products, abandonment and DQ views
├── src/ecom_pipeline/
│   ├── config.py               # env-driven settings (Kafka, Postgres, windows, watermark)
│   ├── schemas.py              # event contract + Spark schema
│   ├── producer.py             # session simulator + Kafka publisher
│   ├── quality.py              # data-quality rules (Spark + Python implementations)
│   ├── transformations.py      # parse / dedupe / windowed aggregations
│   ├── sinks.py                # idempotent upsert writer for foreachBatch
│   ├── streaming_job.py        # wires the six streaming queries
│   └── local_demo.py           # runs the full pipeline on simulated files, no Kafka needed
├── tests/                      # pytest: producer, DQ, transformations, sinks, end-to-end stream
├── .github/workflows/ci.yml    # ruff + pytest (with Java 17 for Spark tests)
├── Makefile
└── requirements*.txt
```

## Event model

Every Kafka message is one JSON event keyed by `session_id`, so a session's events stay ordered within a partition.

```json
{
  "event_id": "8a4f0c1e-...", "event_type": "purchase",
  "event_time": "2026-01-01T12:03:41.250Z",
  "user_id": "u_01042", "session_id": "s_9f2a61b0c3d4",
  "product_id": "p_017", "category": "electronics",
  "price": 129.99, "quantity": 1, "order_id": "o_77c1a2b3c4d5",
  "device": "mobile", "country": "DE", "schema_version": 1
}
```

`event_type` is one of `page_view`, `add_to_cart`, `remove_from_cart`, `checkout_start`, `purchase`.
The simulator walks each session through that funnel, with drop-off at every step, and interleaves many sessions in real time.

## How to run

### Prerequisites
- Docker + Docker Compose v2
- For local development and tests: Python 3.10+ and Java 17 (needed only by the Spark tests)

### 1. Full stack with Docker

```bash
make up        # builds images; starts kafka, kafka-init, postgres, producer, spark-job
make logs      # follow producer + streaming job
make psql      # then query the gold tables, e.g.:
```

```sql
SELECT * FROM revenue_per_minute ORDER BY window_start DESC LIMIT 10;
SELECT * FROM v_top_products_5m WHERE window_start = (SELECT max(window_start) FROM product_activity_5m);
SELECT * FROM v_cart_abandonment_hourly ORDER BY hour DESC;
SELECT * FROM v_dq_last_hour;
```

The Spark UI, including the Structured Streaming tab, is at http://localhost:4040. Run `make down` to stop everything and delete the volumes.

### 2. Local demo, no Docker

Runs the same `start_queries` wiring the production job uses, but reads from simulated JSON files
(one file per micro-batch) and writes the gold tables to SQLite:

```bash
make install
make demo      # python -m ecom_pipeline.local_demo --minutes 30 --workdir ./data/demo
```

### 3. Tests and lint

```bash
make lint      # ruff check + ruff format --check
make test      # all tests (Spark tests are skipped automatically if no JVM is found)
make test-fast # pure-Python tests only
```

### Configuration

All settings are environment variables (see `.env.example`), for example `WATERMARK_DELAY`, `SESSION_GAP`,
`TRIGGER_INTERVAL`, `KAFKA_MAX_OFFSETS_PER_TRIGGER`, and the producer's `PRODUCER_LATE_EVENT_RATIO`,
`PRODUCER_DUPLICATE_RATIO` and `PRODUCER_MALFORMED_RATIO`.

## Sample output

Output of `make demo` (30 simulated minutes, seed 42, default fault-injection ratios) from one local run.
**The data is synthetic**, so these numbers show what the pipeline produces, not real business figures or benchmarks.

```text
revenue_per_minute (first 5 windows)
window_start          revenue   orders  units  buyers
2026-01-01 12:00 UTC   445.33       7     10       7
2026-01-01 12:01 UTC  2755.39      26     59      26
2026-01-01 12:02 UTC  4025.47      32     78      32
2026-01-01 12:03 UTC  5247.79      35     93      35
2026-01-01 12:04 UTC  6971.58      40    114      40
(+8 small windows before 12:00 created by injected late events)

top products by revenue (all 5-minute windows combined)
product_id  category  units_sold   revenue  views
p_002       books            157  59074.39    933
p_005       toys             160   6688.00    962
p_007       toys             135   6508.35    947
p_000       sports           152   5680.24   1022
p_003       books            125   4327.50    951

cart abandonment (sessions closed by the watermark)
sessions_closed=2500  with_cart=1028  purchased=473  abandoned=570  abandonment_rate=0.5545

data quality (15 micro-batches)
total_records=24672  invalid_records=119
errors_by_rule: invalid_event_time=23 invalid_event_type=19 malformed_json=23
                missing_user_id=28 negative_price=26
```

Revenue ramps up over the first minutes because the simulator starts with no active sessions.

## Design decisions

### Exactly-once (effectively-once) results
- **Source → Spark:** Kafka offsets for each micro-batch are written to the checkpoint's offset log *before*
  the batch runs. After a crash the batch is re-planned from exactly the same offset range.
- **File sinks (bronze/silver):** Spark's parquet sink records committed files in `_spark_metadata`, so a
  replayed batch doesn't produce duplicate files. That makes it exactly-once out of the box.
- **Postgres sinks:** `foreachBatch` is at-least-once, so every write is an
  `INSERT ... ON CONFLICT (natural key) DO UPDATE`. Aggregates are *full values per key*, not deltas, which
  means re-applying a batch overwrites a row with the same values. That gives exactly-once *results* without
  2PC or a batch-id ledger. `tests/test_sinks.py` replays a batch and checks this.
- **Producer:** `enable.idempotence=true` + `acks=all` stops broker-side duplicates on retry. Upstream
  duplicates, such as client retries or replays, are removed in Spark with `dropDuplicatesWithinWatermark(event_id)`.

### Late and out-of-order data
- Event-time processing everywhere (`event_ts` from the payload, never the processing time).
- A **10-minute watermark** bounds state. Events within it update their window: in update mode the upsert
  revises the Postgres row. Older events are dropped from the aggregates, but they **still land in the
  bronze lake**, together with `ingest_lag_seconds`, so they can be reconciled by a batch backfill.
- With chained stateful operators (dedup → aggregation), Spark filters late rows using the *previous*
  micro-batch's watermark. In practice the lateness cut-off is the watermark delay plus about one trigger
  interval. The end-to-end test documents this behaviour explicitly.
- Revenue and product metrics use **update mode** for low latency (a window shows up within one trigger and
  is refined as stragglers arrive). Cart sessions use **append mode**, because abandonment is only knowable
  once the session's inactivity gap has passed the watermark, so every emitted row is final.
- A late event that falls outside its original session's gap forms a separate one-event session. That can
  slightly inflate abandonment. Keeping more lateness (a larger watermark) trades memory for accuracy.

### Data quality
- One rule set (`quality.py`) has a Spark implementation for the stream and a pure-Python implementation
  for the producer and the tests. A test runs the same payloads through both and asserts identical
  results, so the two can't drift apart.
- Invalid records are **never silently dropped**. They are written to bronze with `is_valid=false` and a
  `dq_errors` array, and every micro-batch writes counts per rule to `dq_batch_metrics`. The job logs a
  warning when more than 5% of a batch is quarantined.

### Scaling
- Kafka partitions (6) cap read parallelism. Spark creates one task per partition, and
  `maxOffsetsPerTrigger` bounds batch size for predictable latency and back-pressure.
- `session_id` keying keeps a session's events ordered, and the same key could be used to co-partition state.
- **RocksDB state store** keeps window, session and dedup state off the JVM heap, and the watermark bounds it.
- Gold aggregates are small (one row per window/product/session), so collecting them to the driver for the
  upsert is cheap. Raw events go to the lake through distributed parquet writes, never through the driver.
- To scale out: run on a cluster (`--master` k8s/YARN/standalone), raise `spark.sql.shuffle.partitions`,
  add topic partitions, and move checkpoints and lake paths to object storage (S3/GCS/ADLS).

### Trade-offs to be aware of
- Each query subscribes to Kafka independently, which is simple and isolates failures, but reads the
  topic six times. At larger volumes, read once into a transactional bronze table and fan out from it
  (see Future work).
- `approx_count_distinct` (HyperLogLog, rsd = 1%) is used for orders and buyers, because exact distinct
  counts aren't supported in streaming aggregations.
- Ranking for "top products" is done in a Postgres view, because sort/limit isn't allowed on an
  unbounded stream.

## Testing

| Test module                         | What it covers                                                             | Needs JVM |
|-------------------------------------|----------------------------------------------------------------------------|-----------|
| `test_producer.py`                  | funnel ordering, determinism under seed, one order id per session, fault injection | no |
| `test_quality.py`                   | every DQ rule, malformed payloads, Python ↔ Spark rule parity             | parity test only |
| `test_sinks.py`                     | upsert SQL, idempotent replay, update-mode overwrite, rollback (SQLite)   | no |
| `test_transformations.py`           | parsing, dedup, revenue/product windows, session-window abandonment       | yes |
| `test_streaming_integration.py`     | real streaming run: watermark drops late data, dedup, DQ metrics, bronze/silver lake, restart from checkpoint without double counting | yes |

CI (GitHub Actions) runs ruff, then the full pytest suite on Python 3.11 with Temurin Java 17.

## Future work

- Replace the bronze parquet folder with **Delta Lake or Apache Iceberg** (ACID, MERGE, time travel), and fan
  the gold queries out from that table instead of reading Kafka six times.
- **Schema Registry** (Avro/Protobuf) with compatibility checks instead of JSON + `schema_version`.
- A dead-letter Kafka topic for quarantined records, plus a replay tool.
- Observability: export `StreamingQueryListener` progress (input rate, batch duration, state size,
  watermark lag) to Prometheus/Grafana, and alert on DQ ratio and consumer lag.
- Nightly batch reconciliation job comparing gold tables against the full bronze history (catches events
  dropped as too late).
- Deploy on Kubernetes (Spark Operator, Strimzi) with infrastructure as code.
- Great Expectations / Soda checks on the lake tables, and dbt models on top of Postgres.

## License

[MIT](LICENSE)
