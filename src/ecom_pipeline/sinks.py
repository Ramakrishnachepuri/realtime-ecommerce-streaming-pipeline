"""Idempotent sinks used from ``foreachBatch``.

Why upserts?  Spark's checkpoint guarantees each micro-batch is computed from the same
Kafka offset range on every attempt, but ``foreachBatch`` itself is at-least-once: a
batch can be re-executed after a failure. Writing with ``INSERT ... ON CONFLICT DO UPDATE``
keyed on the natural key of each aggregate makes a replay overwrite the same rows with
the same values, which gives effectively-exactly-once results in Postgres.

The writer only depends on a DB-API connection factory and a placeholder style, so the
same code runs against Postgres (psycopg2, ``%s``) in production and SQLite (``?``) in tests.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class TableSpec:
    name: str
    columns: tuple[str, ...]
    key: tuple[str, ...]

    def __post_init__(self) -> None:
        missing = set(self.key) - set(self.columns)
        if missing:
            raise ValueError(f"{self.name}: key columns {sorted(missing)} not in columns")


REVENUE_PER_MINUTE = TableSpec(
    "revenue_per_minute",
    ("window_start", "window_end", "revenue", "orders", "units", "line_items", "buyers"),
    ("window_start",),
)
PRODUCT_ACTIVITY = TableSpec(
    "product_activity_5m",
    (
        "window_start",
        "window_end",
        "product_id",
        "category",
        "views",
        "cart_adds",
        "units_sold",
        "revenue",
    ),
    ("window_start", "product_id"),
)
CART_SESSIONS = TableSpec(
    "cart_sessions",
    (
        "session_id",
        "user_id",
        "session_start",
        "session_end",
        "device",
        "event_count",
        "cart_adds",
        "cart_value",
        "purchased",
        "abandoned",
    ),
    ("session_id", "session_start"),
)
DQ_BATCH_METRICS = TableSpec(
    "dq_batch_metrics",
    ("query_name", "batch_id", "total_records", "valid_records", "invalid_records", "errors_by_rule"),
    ("query_name", "batch_id"),
)


def build_upsert_sql(spec: TableSpec, placeholder: str = "%s") -> str:
    """``INSERT ... ON CONFLICT (key) DO UPDATE`` statement for ``spec``.

    Works on PostgreSQL >= 9.5 and SQLite >= 3.24 (both accept ``excluded``).
    ``updated_at`` is always refreshed so you can see when a window was last revised.
    """
    cols = list(spec.columns) + ["updated_at"]
    non_key = [c for c in cols if c not in spec.key]
    values = ", ".join([placeholder] * len(cols))
    updates = ", ".join(f"{c} = excluded.{c}" for c in non_key)
    return (
        f"INSERT INTO {spec.name} ({', '.join(cols)}) VALUES ({values}) "
        f"ON CONFLICT ({', '.join(spec.key)}) DO UPDATE SET {updates}"
    )


def _normalise(value: Any) -> Any:
    # PySpark returns naive datetimes in the driver's local zone; the job pins TZ=UTC.
    if isinstance(value, datetime) and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def rows_to_params(
    rows: Iterable[Mapping[str, Any]], spec: TableSpec, now: datetime | None = None
) -> list[tuple[Any, ...]]:
    stamp = now or datetime.now(timezone.utc)
    return [tuple(_normalise(row[c]) for c in spec.columns) + (stamp,) for row in rows]


class UpsertWriter:
    """Writes a list of row mappings to one table in a single transaction."""

    def __init__(self, connect: Callable[[], Any], placeholder: str = "%s") -> None:
        self._connect = connect
        self._placeholder = placeholder

    def write(self, spec: TableSpec, rows: Sequence[Mapping[str, Any]]) -> int:
        if not rows:
            return 0
        sql = build_upsert_sql(spec, self._placeholder)
        params = rows_to_params(rows, spec)
        conn = self._connect()
        try:
            cur = conn.cursor()
            cur.executemany(sql, params)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
        log.info("upserted %d rows into %s", len(params), spec.name)
        return len(params)


def postgres_connect_factory(dsn: str) -> Callable[[], Any]:
    def _connect():
        import psycopg2  # imported lazily: only the Spark driver needs it

        return psycopg2.connect(dsn)

    return _connect


def foreach_batch_upsert(writer: UpsertWriter, spec: TableSpec):
    """Return a ``foreachBatch`` function that upserts the micro-batch into ``spec``.

    Aggregated micro-batches are small (one row per window/product/session), so they are
    collected to the driver and written with ``executemany``.
    """

    def _write(batch_df, batch_id: int) -> None:
        rows = [r.asDict() for r in batch_df.select(*spec.columns).collect()]
        n = writer.write(spec, rows)
        log.info("[%s] batch %d -> %d rows", spec.name, batch_id, n)

    return _write


def foreach_batch_dq_metrics(writer: UpsertWriter, query_name: str):
    """``foreachBatch`` function recording data-quality counters for each bronze batch."""
    from pyspark.sql import functions as F

    from ecom_pipeline.transformations import dq_batch_summary

    def _write(batch_df, batch_id: int) -> None:
        batch_df = batch_df.select("is_valid", "dq_errors").persist()
        try:
            counts = batch_df.agg(
                F.count(F.lit(1)).alias("total"),
                F.sum(F.when(F.col("is_valid"), 1).otherwise(0)).alias("valid"),
            ).first()
            total = int(counts["total"] or 0)
            valid = int(counts["valid"] or 0)
            by_rule = {r["rule"]: int(r["count"]) for r in dq_batch_summary(batch_df).collect()}
        finally:
            batch_df.unpersist()
        row = {
            "query_name": query_name,
            "batch_id": batch_id,
            "total_records": total,
            "valid_records": valid,
            "invalid_records": total - valid,
            "errors_by_rule": json.dumps(by_rule, sort_keys=True),
        }
        writer.write(DQ_BATCH_METRICS, [row])
        if total and (total - valid) / total > 0.05:
            log.warning(
                "[dq] batch %d: %d/%d records quarantined %s", batch_id, total - valid, total, by_rule
            )

    return _write
