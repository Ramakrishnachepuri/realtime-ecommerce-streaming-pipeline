"""Spark transformations. Every function takes and returns a DataFrame and works the same
on a streaming DataFrame (Kafka) and on a static one (unit tests), which is what lets the
business logic be tested with a local SparkSession and no Kafka.

Layers
------
* ``parse_events``        raw Kafka ``value`` -> typed columns + ``dq_errors`` (bronze)
* ``valid_events``        drop quarantined rows, watermark, de-duplicate on ``event_id`` (silver)
* ``revenue_per_minute``  tumbling-window revenue (gold)
* ``product_activity``    tumbling-window views / carts / units / revenue per product (gold)
* ``cart_sessions``       session-window cart abandonment per session (gold)
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from ecom_pipeline.quality import spark_dq_errors_column
from ecom_pipeline.schemas import (
    ADD_TO_CART,
    PAGE_VIEW,
    PURCHASE,
    spark_event_schema,
)

EVENT_COLUMNS = [f.name for f in spark_event_schema().fields]


def parse_events(raw: DataFrame) -> DataFrame:
    """Decode JSON payloads and attach data-quality flags.

    Input columns: ``value`` (string or binary) and optionally ``timestamp`` (the Kafka
    broker/ingest timestamp). Rows are never dropped here: invalid records stay in the
    bronze layer with a non-empty ``dq_errors`` array so they can be inspected/replayed.
    """
    has_ingest_ts = "timestamp" in raw.columns
    value = F.col("value").cast("string")
    ingest_ts = F.col("timestamp") if has_ingest_ts else F.current_timestamp()

    parsed = raw.select(
        value.alias("raw_value"),
        ingest_ts.alias("ingest_ts"),
        # json_object_keys returns NULL for anything that is not a JSON object.
        F.json_object_keys(value).isNull().alias("_malformed"),
        F.from_json(value, spark_event_schema()).alias("e"),
    )

    typed = parsed.select(
        "raw_value",
        "ingest_ts",
        "_malformed",
        *[F.col(f"e.{c}").alias(c) for c in EVENT_COLUMNS],
    ).withColumn("event_ts", F.to_timestamp("event_time"))

    flagged = typed.withColumn("dq_errors", spark_dq_errors_column())
    return (
        flagged.withColumn("is_valid", F.size("dq_errors") == 0)
        .withColumn(
            "ingest_lag_seconds",
            F.col("ingest_ts").cast("double") - F.col("event_ts").cast("double"),
        )
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("ingest_date", F.to_date("ingest_ts"))
        .drop("_malformed")
    )


def valid_events(parsed: DataFrame, watermark_delay: str) -> DataFrame:
    """Silver layer: valid rows only, watermarked on event time, de-duplicated.

    ``dropDuplicatesWithinWatermark`` keeps de-dup state only for ``watermark_delay``,
    so state stays bounded while still removing producer retries / replays.
    """
    clean = (
        parsed.where(F.col("is_valid"))
        .drop("raw_value", "dq_errors", "is_valid")
        .withWatermark("event_ts", watermark_delay)
    )
    if clean.isStreaming:
        return clean.dropDuplicatesWithinWatermark(["event_id"])
    # Batch DataFrames (backfills, unit tests): a plain global de-dup is equivalent.
    return clean.dropDuplicates(["event_id"])


def _line_amount() -> Column:
    return (F.col("price") * F.col("quantity")).cast("decimal(14,2)")


def revenue_per_minute(events: DataFrame, window_duration: str = "1 minute") -> DataFrame:
    """Gross revenue, orders and units per tumbling event-time window.

    ``approx_count_distinct`` is used for orders because exact distinct counts are not
    supported in streaming aggregations; with rsd=0.01 the error is negligible at
    per-minute order volumes.
    """
    purchases = events.where(F.col("event_type") == PURCHASE)
    return (
        purchases.groupBy(F.window("event_ts", window_duration).alias("w"))
        .agg(
            F.sum(_line_amount()).cast("decimal(16,2)").alias("revenue"),
            F.approx_count_distinct("order_id", rsd=0.01).alias("orders"),
            F.sum("quantity").cast("long").alias("units"),
            F.count(F.lit(1)).alias("line_items"),
            F.approx_count_distinct("user_id", rsd=0.01).alias("buyers"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "revenue",
            "orders",
            "units",
            "line_items",
            "buyers",
        )
    )


def product_activity(events: DataFrame, window_duration: str = "5 minutes") -> DataFrame:
    """Funnel counters and revenue per product per tumbling window.

    "Top products" is a ranking over this table; ranking (sort/limit) is not allowed on
    an unbounded stream, so it is done downstream (``v_top_products`` view in Postgres).
    """
    relevant = events.where(F.col("event_type").isin(PAGE_VIEW, ADD_TO_CART, PURCHASE))
    is_purchase = F.col("event_type") == PURCHASE
    return (
        relevant.groupBy(
            F.window("event_ts", window_duration).alias("w"),
            "product_id",
            "category",
        )
        .agg(
            F.sum(F.when(F.col("event_type") == PAGE_VIEW, 1).otherwise(0)).alias("views"),
            F.sum(F.when(F.col("event_type") == ADD_TO_CART, F.col("quantity")).otherwise(0))
            .cast("long")
            .alias("cart_adds"),
            F.sum(F.when(is_purchase, F.col("quantity")).otherwise(0)).cast("long").alias("units_sold"),
            F.coalesce(F.sum(F.when(is_purchase, _line_amount())), F.lit(0))
            .cast("decimal(16,2)")
            .alias("revenue"),
        )
        .where(F.col("product_id").isNotNull())
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "product_id",
            "category",
            "views",
            "cart_adds",
            "units_sold",
            "revenue",
        )
    )


def cart_sessions(events: DataFrame, session_gap: str = "5 minutes") -> DataFrame:
    """One row per user session (session window with an inactivity ``session_gap``).

    A session is *abandoned* when it added something to the cart but never purchased.
    In append mode a session is emitted only after the watermark passes its end, i.e.
    once we are sure no more events can arrive for it, so ``abandoned`` is final.
    """
    is_cart = F.col("event_type") == ADD_TO_CART
    is_purchase = F.col("event_type") == PURCHASE
    return (
        events.groupBy(
            F.session_window("event_ts", session_gap).alias("s"),
            "session_id",
            "user_id",
        )
        .agg(
            F.count(F.lit(1)).alias("event_count"),
            F.sum(F.when(is_cart, F.col("quantity")).otherwise(0)).cast("long").alias("cart_adds"),
            F.coalesce(F.sum(F.when(is_cart, _line_amount())), F.lit(0))
            .cast("decimal(16,2)")
            .alias("cart_value"),
            F.max(F.when(is_purchase, 1).otherwise(0)).alias("_purchased"),
            F.first("device", ignorenulls=True).alias("device"),
        )
        .select(
            "session_id",
            "user_id",
            F.col("s.start").alias("session_start"),
            F.col("s.end").alias("session_end"),
            "device",
            "event_count",
            "cart_adds",
            "cart_value",
            (F.col("_purchased") == 1).alias("purchased"),
            ((F.col("cart_adds") > 0) & (F.col("_purchased") == 0)).alias("abandoned"),
        )
    )


def dq_batch_summary(parsed_batch: DataFrame) -> DataFrame:
    """Per micro-batch data-quality counters (static DataFrame, used inside foreachBatch)."""
    exploded = parsed_batch.select(F.explode("dq_errors").alias("rule"))
    return exploded.groupBy("rule").count()
