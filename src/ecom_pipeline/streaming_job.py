"""Spark Structured Streaming job: Kafka -> bronze/silver lake (parquet) + Postgres gold tables.

Run inside the ``spark-job`` container (see docker-compose.yml) or locally with::

    make stream

Queries started (each has its own checkpoint, so they recover independently):

=====================  ===============================  ===========  ===================
query                  output                           mode         guarantee
=====================  ===============================  ===========  ===================
bronze_events          lake/bronze/events (parquet)     append       exactly-once (file sink log)
dq_metrics             Postgres dq_batch_metrics        foreachBatch idempotent upsert on batch_id
silver_events          lake/silver/events (parquet)     append       exactly-once (file sink log)
revenue_per_minute     Postgres revenue_per_minute      update       idempotent upsert
product_activity       Postgres product_activity_5m     update       idempotent upsert
cart_sessions          Postgres cart_sessions           append       idempotent upsert
=====================  ===============================  ===========  ===================
"""

from __future__ import annotations

import logging
import os
import time
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from ecom_pipeline import sinks, transformations
from ecom_pipeline.config import KafkaConfig, PostgresConfig, StreamingConfig

log = logging.getLogger("ecom_pipeline.streaming_job")

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"


@dataclass(frozen=True)
class Trigger:
    """Either a fixed processing-time interval or a one-off ``availableNow`` run."""

    processing_time: str | None = None
    available_now: bool = False

    def apply(self, writer):
        if self.available_now:
            return writer.trigger(availableNow=True)
        return writer.trigger(processingTime=self.processing_time or "30 seconds")


def build_spark(app_name: str = "realtime-ecommerce-streaming", shuffle_partitions: int = 4):
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        # RocksDB keeps large dedup/window state off the JVM heap.
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .config("spark.sql.streaming.stateStore.stateSchemaCheck", "true")
        .getOrCreate()
    )


def read_kafka(spark: SparkSession, cfg: KafkaConfig) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.bootstrap_servers)
        .option("subscribe", cfg.topic)
        .option("startingOffsets", cfg.starting_offsets)
        .option("maxOffsetsPerTrigger", cfg.max_offsets_per_trigger)
        .option("failOnDataLoss", "false")
        .load()
        .select("value", "timestamp")
    )


def start_queries(
    raw: DataFrame,
    cfg: StreamingConfig,
    writer: sinks.UpsertWriter,
    trigger: Trigger,
) -> list[StreamingQuery]:
    """Wire every sink onto a raw stream with ``value`` (+ optional ``timestamp``) columns."""
    ckpt = cfg.checkpoint_path.rstrip("/")
    lake = cfg.lake_path.rstrip("/")

    parsed = transformations.parse_events(raw)
    silver = transformations.valid_events(parsed, cfg.watermark_delay)

    queries: list[StreamingQuery] = []

    def _start(name: str, writer_obj) -> None:
        q = trigger.apply(writer_obj.queryName(name).option("checkpointLocation", f"{ckpt}/{name}")).start()
        log.info("started query %s (id=%s)", name, q.id)
        queries.append(q)

    _start(
        "bronze_events",
        parsed.drop("event_date")
        .writeStream.format("parquet")
        .option("path", f"{lake}/bronze/events")
        .partitionBy("ingest_date", "is_valid")
        .outputMode("append"),
    )
    _start(
        "dq_metrics",
        parsed.writeStream.foreachBatch(sinks.foreach_batch_dq_metrics(writer, "bronze_events")),
    )
    _start(
        "silver_events",
        silver.writeStream.format("parquet")
        .option("path", f"{lake}/silver/events")
        .partitionBy("event_date")
        .outputMode("append"),
    )
    _start(
        "revenue_per_minute",
        transformations.revenue_per_minute(silver, cfg.revenue_window)
        .writeStream.outputMode("update")
        .foreachBatch(sinks.foreach_batch_upsert(writer, sinks.REVENUE_PER_MINUTE)),
    )
    _start(
        "product_activity",
        transformations.product_activity(silver, cfg.product_window)
        .writeStream.outputMode("update")
        .foreachBatch(sinks.foreach_batch_upsert(writer, sinks.PRODUCT_ACTIVITY)),
    )
    _start(
        "cart_sessions",
        transformations.cart_sessions(silver, cfg.session_gap)
        .writeStream.outputMode("append")
        .foreachBatch(sinks.foreach_batch_upsert(writer, sinks.CART_SESSIONS)),
    )
    return queries


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    # Collected timestamps are converted with the driver's local zone; pin it to UTC.
    os.environ["TZ"] = "UTC"
    time.tzset()

    kafka_cfg, pg_cfg, stream_cfg = KafkaConfig(), PostgresConfig(), StreamingConfig()
    spark = build_spark(shuffle_partitions=stream_cfg.shuffle_partitions)
    spark.sparkContext.setLogLevel("WARN")

    writer = sinks.UpsertWriter(sinks.postgres_connect_factory(pg_cfg.dsn()), placeholder="%s")
    raw = read_kafka(spark, kafka_cfg)
    start_queries(raw, stream_cfg, writer, Trigger(processing_time=stream_cfg.trigger_interval))
    log.info("streaming from %s/%s", kafka_cfg.bootstrap_servers, kafka_cfg.topic)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
