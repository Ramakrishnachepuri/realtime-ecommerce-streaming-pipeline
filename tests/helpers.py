"""Small builders for test events."""

from __future__ import annotations

import itertools
import json
from datetime import datetime, timedelta, timezone
from typing import Any

BASE = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
_ids = itertools.count()


def ts(seconds: float) -> str:
    t = BASE + timedelta(seconds=seconds)
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


def event(
    event_type: str,
    at: float,
    *,
    session: str = "s1",
    user: str = "u1",
    product: str | None = "p_001",
    category: str | None = "books",
    price: float | None = 10.0,
    quantity: int | None = 1,
    order: str | None = None,
    event_id: str | None = None,
    **overrides: Any,
) -> dict[str, Any]:
    e: dict[str, Any] = {
        "event_id": event_id or f"e{next(_ids)}",
        "event_type": event_type,
        "event_time": ts(at),
        "user_id": user,
        "session_id": session,
        "product_id": product,
        "category": category,
        "price": price,
        "quantity": quantity,
        "order_id": order,
        "device": "mobile",
        "country": "US",
        "schema_version": 1,
    }
    e.update(overrides)
    return e


def raw_df(spark, payloads: list[dict[str, Any] | str]):
    """DataFrame shaped like the Kafka source (``value`` column only)."""
    rows = [(p if isinstance(p, str) else json.dumps(p),) for p in payloads]
    return spark.createDataFrame(rows, "value string")
