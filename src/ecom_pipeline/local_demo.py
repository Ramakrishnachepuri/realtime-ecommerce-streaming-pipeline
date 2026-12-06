"""Run the full streaming pipeline locally with no Kafka and no Postgres.

The simulator generates ``--minutes`` of traffic on a simulated clock, writes it as
one JSON-lines file per simulated minute, and the *same* ``start_queries`` wiring used in
production consumes the folder with a file source (one file per micro-batch, so the
watermark advances like it would on a live stream). Gold tables land in SQLite using
the portable ``sql/01_schema.sql``.

    python -m ecom_pipeline.local_demo --minutes 20 --workdir ./data/demo
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from ecom_pipeline.config import ProducerConfig, StreamingConfig
from ecom_pipeline.producer import SessionSimulator

REPO_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_SQL = REPO_ROOT / "sql" / "01_schema.sql"
DEMO_START = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)

sqlite3.register_adapter(Decimal, lambda d: str(d))
sqlite3.register_adapter(datetime, lambda d: d.isoformat())


def write_simulated_traffic(
    out_dir: Path,
    minutes: int,
    seed: int,
    minutes_per_file: int = 2,
    start: datetime = DEMO_START,
    cfg: ProducerConfig | None = None,
) -> int:
    """Write ``minutes`` of traffic as JSON-lines files; returns the number of messages."""
    out_dir.mkdir(parents=True, exist_ok=True)
    sim = SessionSimulator(cfg or ProducerConfig(), seed=seed)
    clock = start
    total = 0
    for i in range(0, minutes, minutes_per_file):
        lines = []
        for _ in range(60 * 4 * min(minutes_per_file, minutes - i)):  # 4 ticks per second
            clock += timedelta(milliseconds=250)
            lines.extend(value for _key, value in sim.messages(clock))
        path = out_dir / f"events-{i:04d}.json"
        path.write_text("\n".join(lines) + "\n")
        # The file source orders files by modification time; make that order explicit.
        mtime = 1_700_000_000 + i
        os.utime(path, (mtime, mtime))
        total += len(lines)
    return total


def init_sqlite(db_path: Path) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(SCHEMA_SQL.read_text())
        conn.commit()
    finally:
        conn.close()


def run(
    workdir: Path, minutes: int, seed: int, minutes_per_file: int = 2, cfg: ProducerConfig | None = None
) -> Path:
    from ecom_pipeline.sinks import UpsertWriter
    from ecom_pipeline.streaming_job import Trigger, build_spark, start_queries

    os.environ["TZ"] = "UTC"
    time.tzset()
    if workdir.exists():
        shutil.rmtree(workdir)
    incoming = workdir / "incoming"
    n = write_simulated_traffic(incoming, minutes, seed, minutes_per_file, cfg=cfg)
    logging.info("wrote %d simulated messages to %s", n, incoming)

    db_path = workdir / "gold.sqlite"
    init_sqlite(db_path)

    spark = build_spark("ecom-local-demo", shuffle_partitions=2)
    spark.sparkContext.setLogLevel("ERROR")
    raw = spark.readStream.format("text").option("maxFilesPerTrigger", 1).load(str(incoming))
    stream_cfg = StreamingConfig(
        lake_path=str(workdir / "lake"), checkpoint_path=str(workdir / "checkpoints")
    )
    writer = UpsertWriter(lambda: sqlite3.connect(db_path), placeholder="?")
    for q in start_queries(raw, stream_cfg, writer, Trigger(available_now=True)):
        q.awaitTermination()
    return db_path


def summarise(db_path: Path) -> dict:
    """Read back the gold tables (the same questions the Postgres views answer)."""
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    start = DEMO_START.isoformat()
    try:
        q = conn.execute
        revenue = [
            dict(r)
            for r in q(
                """SELECT window_start, revenue, orders, units, buyers FROM revenue_per_minute
                   WHERE window_start >= ? ORDER BY window_start LIMIT 5""",
                (start,),
            )
        ]
        late_windows = q(
            "SELECT COUNT(*) FROM revenue_per_minute WHERE window_start < ?", (start,)
        ).fetchone()[0]
        top = [
            dict(r)
            for r in q(
                """SELECT product_id, category, SUM(units_sold) AS units_sold,
                          ROUND(SUM(revenue), 2) AS revenue, SUM(views) AS views
                   FROM product_activity_5m GROUP BY product_id, category
                   ORDER BY SUM(revenue) DESC LIMIT 5"""
            )
        ]
        abandonment = dict(
            q(
                """SELECT COUNT(*) AS sessions_closed,
                          SUM(cart_adds > 0) AS sessions_with_cart,
                          SUM(purchased) AS sessions_purchased,
                          SUM(abandoned) AS sessions_abandoned,
                          ROUND(1.0 * SUM(abandoned) / NULLIF(SUM(cart_adds > 0), 0), 4) AS abandonment_rate
                   FROM cart_sessions"""
            ).fetchone()
        )
        dq = dict(
            q(
                """SELECT COUNT(*) AS batches, SUM(total_records) AS total_records,
                          SUM(invalid_records) AS invalid_records FROM dq_batch_metrics"""
            ).fetchone()
        )
        rules: dict[str, int] = {}
        for (blob,) in q("SELECT errors_by_rule FROM dq_batch_metrics"):
            for k, v in json.loads(blob).items():
                rules[k] = rules.get(k, 0) + v
        dq["errors_by_rule"] = dict(sorted(rules.items()))
        return {
            "revenue_per_minute_first_5": revenue,
            "revenue_windows_before_start_from_late_events": late_windows,
            "top_products_by_revenue": top,
            "cart_abandonment": abandonment,
            "data_quality": dq,
        }
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--minutes", type=int, default=20)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--minutes-per-file", type=int, default=2, help="simulated minutes per micro-batch")
    parser.add_argument("--workdir", type=Path, default=Path("./data/demo"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    db_path = run(args.workdir, args.minutes, args.seed, args.minutes_per_file)
    print(json.dumps(summarise(db_path), indent=2, default=str))


if __name__ == "__main__":
    main()
