"""Data-quality rules, defined once and evaluated both in pure Python and in Spark.

Each rule has a stable name (it ends up in the ``dq_errors`` column of quarantined
records and in the ``dq_batch_metrics`` table) and two equivalent implementations:

* ``py``    - takes the decoded event ``dict`` plus the parsed event time and returns
              ``True`` when the event *violates* the rule. Used by the producer's
              self-check and by unit tests that run without a JVM.
* ``spark`` - builds a boolean ``Column`` that is ``True`` on violation. Used by the
              streaming job to flag records in a single pass (no extra shuffles).

A test (``tests/test_quality.py``) feeds the same events through both paths and asserts
identical results, so the two implementations cannot drift apart silently.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from ecom_pipeline.schemas import EVENT_TYPES, PRODUCT_EVENT_TYPES, PURCHASE

MALFORMED_JSON = "malformed_json"


def _blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


def _to_decimal(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def parse_event_time(value: Any) -> datetime | None:
    """Parse an ISO-8601 timestamp (``...Z`` or ``+00:00``) into an aware UTC datetime."""
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


@dataclass(frozen=True)
class Rule:
    name: str
    description: str
    py: Callable[[dict[str, Any], datetime | None], bool]
    spark: Callable[[], Any]  # returns pyspark.sql.Column; built lazily


def _spark_blank(col_name: str):
    from pyspark.sql import functions as F

    c = F.col(col_name)
    return c.isNull() | (F.trim(c) == "")


def _spark_is_product_event():
    from pyspark.sql import functions as F

    return F.col("event_type").isin(*sorted(PRODUCT_EVENT_TYPES))


def _spark_invalid_event_type():
    from pyspark.sql import functions as F

    return F.col("event_type").isNull() | ~F.col("event_type").isin(*sorted(EVENT_TYPES))


def _spark_invalid_event_time():
    from pyspark.sql import functions as F

    return F.col("event_ts").isNull()


def _spark_missing_price():
    from pyspark.sql import functions as F

    return _spark_is_product_event() & F.col("price").isNull()


def _spark_negative_price():
    from pyspark.sql import functions as F

    return F.col("price").isNotNull() & (F.col("price") < 0)


def _spark_invalid_quantity():
    from pyspark.sql import functions as F

    q = F.col("quantity")
    return _spark_is_product_event() & (q.isNull() | (q < 1))


def _spark_missing_order_id():
    from pyspark.sql import functions as F

    return (F.col("event_type") == PURCHASE) & _spark_blank("order_id")


def _py_invalid_quantity(e: dict[str, Any], _ts: datetime | None) -> bool:
    if e.get("event_type") not in PRODUCT_EVENT_TYPES:
        return False
    q = e.get("quantity")
    return not isinstance(q, int) or isinstance(q, bool) or q < 1


def _py_negative_price(e: dict[str, Any], _ts: datetime | None) -> bool:
    price = _to_decimal(e.get("price"))
    return price is not None and price < 0


RULES: tuple[Rule, ...] = (
    Rule(
        "missing_event_id",
        "event_id is null or blank",
        lambda e, ts: _blank(e.get("event_id")),
        lambda: _spark_blank("event_id"),
    ),
    Rule(
        "invalid_event_type",
        "event_type is not one of the known event types",
        lambda e, ts: e.get("event_type") not in EVENT_TYPES,
        _spark_invalid_event_type,
    ),
    Rule(
        "invalid_event_time",
        "event_time is missing or not ISO-8601",
        lambda e, ts: ts is None,
        _spark_invalid_event_time,
    ),
    Rule(
        "missing_user_id",
        "user_id is null or blank",
        lambda e, ts: _blank(e.get("user_id")),
        lambda: _spark_blank("user_id"),
    ),
    Rule(
        "missing_session_id",
        "session_id is null or blank",
        lambda e, ts: _blank(e.get("session_id")),
        lambda: _spark_blank("session_id"),
    ),
    Rule(
        "missing_product_id",
        "cart/purchase event without product_id",
        lambda e, ts: e.get("event_type") in PRODUCT_EVENT_TYPES and _blank(e.get("product_id")),
        lambda: _spark_is_product_event() & _spark_blank("product_id"),
    ),
    Rule(
        "missing_price",
        "cart/purchase event without price",
        lambda e, ts: e.get("event_type") in PRODUCT_EVENT_TYPES and _to_decimal(e.get("price")) is None,
        _spark_missing_price,
    ),
    Rule(
        "negative_price",
        "price is below zero",
        _py_negative_price,
        _spark_negative_price,
    ),
    Rule(
        "invalid_quantity",
        "cart/purchase event with missing or non-positive quantity",
        _py_invalid_quantity,
        _spark_invalid_quantity,
    ),
    Rule(
        "missing_order_id",
        "purchase event without order_id",
        lambda e, ts: e.get("event_type") == PURCHASE and _blank(e.get("order_id")),
        _spark_missing_order_id,
    ),
)

RULE_NAMES: tuple[str, ...] = (MALFORMED_JSON,) + tuple(r.name for r in RULES)


def validate_event(event: dict[str, Any]) -> list[str]:
    """Return the names of every rule the event violates (empty list == valid)."""
    if not isinstance(event, dict):
        return [MALFORMED_JSON]
    ts = parse_event_time(event.get("event_time"))
    return [rule.name for rule in RULES if rule.py(event, ts)]


def validate_payload(payload: str | bytes) -> list[str]:
    """Validate a raw Kafka message value (JSON text)."""
    try:
        event = json.loads(payload)
    except (TypeError, ValueError):
        return [MALFORMED_JSON]
    return validate_event(event)


def spark_dq_errors_column():
    """Array<string> column with the names of violated rules.

    Expects a DataFrame with the parsed event columns, an ``event_ts`` timestamp and a
    boolean ``_malformed`` flag (payload did not parse as a JSON object). A malformed
    payload reports only ``malformed_json`` because its other fields are meaningless.
    """
    from pyspark.sql import functions as F

    checks = [F.when(rule.spark(), F.lit(rule.name)) for rule in RULES]
    field_errors = F.filter(F.array(*checks), lambda x: x.isNotNull())
    return F.when(F.col("_malformed"), F.array(F.lit(MALFORMED_JSON))).otherwise(field_errors)
