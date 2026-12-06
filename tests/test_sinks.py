from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from ecom_pipeline import sinks

SCHEMA = Path(__file__).resolve().parents[1] / "sql" / "01_schema.sql"

sqlite3.register_adapter(Decimal, str)
sqlite3.register_adapter(datetime, lambda d: d.isoformat())


def test_build_upsert_sql_postgres_style():
    sql = sinks.build_upsert_sql(sinks.REVENUE_PER_MINUTE)
    assert sql.startswith("INSERT INTO revenue_per_minute (window_start, window_end, revenue")
    assert sql.count("%s") == len(sinks.REVENUE_PER_MINUTE.columns) + 1
    assert "ON CONFLICT (window_start) DO UPDATE SET" in sql
    assert "window_start = excluded.window_start" not in sql  # keys are never updated
    assert "updated_at = excluded.updated_at" in sql


def test_table_spec_rejects_unknown_key():
    with pytest.raises(ValueError):
        sinks.TableSpec("t", ("a", "b"), ("c",))


def test_rows_to_params_makes_timestamps_utc_aware():
    row = {c: 1 for c in sinks.REVENUE_PER_MINUTE.columns}
    row["window_start"] = datetime(2026, 1, 1, 12, 0)
    now = datetime(2026, 1, 1, 13, 0, tzinfo=timezone.utc)
    (params,) = sinks.rows_to_params([row], sinks.REVENUE_PER_MINUTE, now=now)
    assert params[0].tzinfo is timezone.utc
    assert params[-1] == now


@pytest.fixture()
def sqlite_writer(tmp_path):
    db = tmp_path / "gold.sqlite"
    conn = sqlite3.connect(db)
    conn.executescript(SCHEMA.read_text())
    conn.close()
    return db, sinks.UpsertWriter(lambda: sqlite3.connect(db), placeholder="?")


def _revenue_row(start_minute: int, revenue: str, orders: int):
    return {
        "window_start": datetime(2026, 1, 1, 12, start_minute),
        "window_end": datetime(2026, 1, 1, 12, start_minute + 1),
        "revenue": Decimal(revenue),
        "orders": orders,
        "units": orders,
        "line_items": orders,
        "buyers": orders,
    }


def test_upsert_is_idempotent_on_replay(sqlite_writer):
    db, writer = sqlite_writer
    batch = [_revenue_row(0, "10.00", 1), _revenue_row(1, "20.00", 2)]
    writer.write(sinks.REVENUE_PER_MINUTE, batch)
    writer.write(sinks.REVENUE_PER_MINUTE, batch)  # Spark re-executes the same batch
    rows = (
        sqlite3.connect(db)
        .execute("SELECT revenue, orders FROM revenue_per_minute ORDER BY window_start")
        .fetchall()
    )
    assert rows == [(10, 1), (20, 2)]


def test_update_mode_overwrites_window_with_latest_aggregate(sqlite_writer):
    db, writer = sqlite_writer
    writer.write(sinks.REVENUE_PER_MINUTE, [_revenue_row(0, "10.00", 1)])
    # a late event inside the watermark revises the same window
    writer.write(sinks.REVENUE_PER_MINUTE, [_revenue_row(0, "35.50", 2)])
    rows = sqlite3.connect(db).execute("SELECT revenue, orders FROM revenue_per_minute").fetchall()
    assert rows == [(35.5, 2)]


def test_empty_batch_is_a_noop():
    def _boom():
        raise AssertionError("should not connect for an empty batch")

    assert sinks.UpsertWriter(_boom).write(sinks.CART_SESSIONS, []) == 0


def test_failed_write_rolls_back(sqlite_writer):
    db, writer = sqlite_writer
    bad = _revenue_row(0, "1.00", 1)
    bad["orders"] = None  # violates NOT NULL
    with pytest.raises(sqlite3.IntegrityError):
        writer.write(sinks.REVENUE_PER_MINUTE, [_revenue_row(5, "2.00", 1), bad])
    assert sqlite3.connect(db).execute("SELECT COUNT(*) FROM revenue_per_minute").fetchone() == (0,)
