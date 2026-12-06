"""Event contract shared by the producer, the data-quality rules and the Spark job.

The wire format is one JSON object per Kafka message, keyed by ``session_id`` so all
events of a session land on the same partition and keep their relative order.

Example ``purchase`` event::

    {
      "event_id": "4f1c...", "event_type": "purchase",
      "event_time": "2026-01-01T12:00:03.120Z",
      "user_id": "u_1042", "session_id": "s_9f2a...",
      "product_id": "p_017", "category": "electronics",
      "price": 129.99, "quantity": 1, "order_id": "o_77c1...",
      "device": "mobile", "country": "US", "schema_version": 1
    }
"""

from __future__ import annotations

PAGE_VIEW = "page_view"
ADD_TO_CART = "add_to_cart"
REMOVE_FROM_CART = "remove_from_cart"
CHECKOUT_START = "checkout_start"
PURCHASE = "purchase"

EVENT_TYPES: frozenset[str] = frozenset({PAGE_VIEW, ADD_TO_CART, REMOVE_FROM_CART, CHECKOUT_START, PURCHASE})

# Event types that must reference a product with a price and a positive quantity.
PRODUCT_EVENT_TYPES: frozenset[str] = frozenset({ADD_TO_CART, REMOVE_FROM_CART, PURCHASE})

SCHEMA_VERSION = 1

# Column order of the parsed event, used by both Spark and pure-Python code paths.
EVENT_FIELDS: tuple[str, ...] = (
    "event_id",
    "event_type",
    "event_time",
    "user_id",
    "session_id",
    "product_id",
    "category",
    "price",
    "quantity",
    "order_id",
    "device",
    "country",
    "schema_version",
)


def spark_event_schema():
    """Spark schema for the JSON payload.

    ``event_time`` is read as a string and converted explicitly so that an
    unparseable timestamp becomes a data-quality error instead of a silent null.
    Imported lazily so the producer does not need pyspark installed.
    """
    from pyspark.sql.types import (
        DecimalType,
        IntegerType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("event_id", StringType()),
            StructField("event_type", StringType()),
            StructField("event_time", StringType()),
            StructField("user_id", StringType()),
            StructField("session_id", StringType()),
            StructField("product_id", StringType()),
            StructField("category", StringType()),
            StructField("price", DecimalType(12, 2)),
            StructField("quantity", IntegerType()),
            StructField("order_id", StringType()),
            StructField("device", StringType()),
            StructField("country", StringType()),
            StructField("schema_version", IntegerType()),
        ]
    )
