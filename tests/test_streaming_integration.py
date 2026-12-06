"""End-to-end streaming test: file source -> start_queries (production wiring) -> SQLite.

Exercises watermarking, late-data handling, de-duplication and checkpoint-based
recovery without Kafka or Postgres.
"""

from __future__ import annotations

import json
import os
import sqlite3
from decimal import Decimal

import pytest

from tests.helpers import event

pytestmark = pytest.mark.spark


def _write(path, events, mtime):
    path.write_text("\n".join(e if isinstance(e, str) else json.dumps(e) for e in events) + "\n")
    os.utime(path, (mtime, mtime))


def _run(spark, incoming, workdir, db):
    from ecom_pipeline.config import StreamingConfig
    from ecom_pipeline.sinks import UpsertWriter
    from ecom_pipeline.streaming_job import Trigger, start_queries

    raw = spark.readStream.format("text").option("maxFilesPerTrigger", 1).load(str(incoming))
    cfg = StreamingConfig(
        lake_path=str(workdir / "lake"),
        checkpoint_path=str(workdir / "checkpoints"),
        watermark_delay="2 minutes",
        revenue_window="1 minute",
        product_window="5 minutes",
        session_gap="1 minute",
    )
    writer = UpsertWriter(lambda: sqlite3.connect(db), placeholder="?")
    for q in start_queries(raw, cfg, writer, Trigger(available_now=True)):
        q.awaitTermination()


def test_pipeline_end_to_end(spark, tmp_path):
    from ecom_pipeline.local_demo import init_sqlite

    sqlite3.register_adapter(Decimal, str)
    incoming = tmp_path / "incoming"
    incoming.mkdir()
    db = tmp_path / "gold.sqlite"
    init_sqlite(db)

    dup = event("purchase", 10, order="o1", price=10.0, quantity=1, session="s1", event_id="dup-1")
    # batch 1: minute 12:00
    _write(
        incoming / "b1.json",
        [
            event("add_to_cart", 5, session="s1", price=10.0),
            dup,
            dict(dup),  # duplicate delivery
            event("add_to_cart", 20, session="s2", user="u2", price=7.5, quantity=2),
            event("purchase", 30, order="o1", price=None, session="s1"),  # invalid -> quarantine
            "{not json",
        ],
        1_700_000_000,
    )
    # batch 2: event time jumps to 12:06 -> watermark = 12:04, closes sessions s1/s2
    _write(
        incoming / "b2.json", [event("page_view", 360, session="s3", user="u3", quantity=None)], 1_700_000_001
    )
    # batch 3: still 12:06. With chained stateful operators (dedup -> aggregate) Spark
    # filters late rows with the watermark of the *previous* batch, so lateness is
    # enforced one micro-batch after the watermark moves.
    _write(
        incoming / "b3.json", [event("page_view", 362, session="s3", user="u3", quantity=None)], 1_700_000_002
    )
    # batch 4: a purchase for 12:00 arrives after the watermark passed -> dropped from gold
    _write(
        incoming / "b4.json",
        [
            event("purchase", 15, order="o_late", price=500.0, session="s9", user="u9"),
            event("page_view", 365, session="s3", user="u3", quantity=None),
        ],
        1_700_000_003,
    )

    _run(spark, incoming, tmp_path, db)
    conn = sqlite3.connect(db)

    rev = conn.execute(
        "SELECT revenue, orders, units FROM revenue_per_minute ORDER BY window_start"
    ).fetchall()
    assert rev == [(10, 1, 1)], "duplicate removed, late purchase excluded"

    sessions = dict(conn.execute("SELECT session_id, abandoned FROM cart_sessions").fetchall())
    assert sessions == {"s1": 0, "s2": 1}

    total, invalid = conn.execute(
        "SELECT SUM(total_records), SUM(invalid_records) FROM dq_batch_metrics"
    ).fetchone()
    assert (total, invalid) == (10, 2)

    # bronze keeps everything (incl. duplicates, invalid and late rows); silver is clean
    bronze = spark.read.parquet(str(tmp_path / "lake" / "bronze" / "events"))
    assert bronze.count() == 10
    assert bronze.where("is_valid = false").count() == 2
    silver = spark.read.parquet(str(tmp_path / "lake" / "silver" / "events"))
    assert silver.where("event_id = 'dup-1'").count() == 1
    assert silver.where("order_id = 'o_late'").count() == 0

    # Restart on the same checkpoints with one more file: only new data is processed,
    # nothing is double counted.
    _write(
        incoming / "b5.json",
        [event("purchase", 370, order="o2", price=4.0, quantity=3, session="s3", user="u3")],
        1_700_000_004,
    )
    _run(spark, incoming, tmp_path, db)
    rev = conn.execute(
        "SELECT revenue, orders, units FROM revenue_per_minute ORDER BY window_start"
    ).fetchall()
    assert rev == [(10, 1, 1), (12, 1, 3)]
    assert conn.execute("SELECT SUM(total_records) FROM dq_batch_metrics").fetchone() == (11,)
