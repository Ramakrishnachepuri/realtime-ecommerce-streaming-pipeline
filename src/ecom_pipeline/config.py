"""Runtime configuration, read from environment variables with sensible local defaults.

Every setting can be overridden with an environment variable of the same name
(upper-cased), which is how docker-compose wires the services together.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def _env_float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _env_int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap_servers: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"))
    topic: str = field(default_factory=lambda: _env("KAFKA_TOPIC", "ecommerce.events"))
    starting_offsets: str = field(default_factory=lambda: _env("KAFKA_STARTING_OFFSETS", "earliest"))
    max_offsets_per_trigger: int = field(
        default_factory=lambda: _env_int("KAFKA_MAX_OFFSETS_PER_TRIGGER", 50_000)
    )


@dataclass(frozen=True)
class PostgresConfig:
    host: str = field(default_factory=lambda: _env("POSTGRES_HOST", "localhost"))
    port: int = field(default_factory=lambda: _env_int("POSTGRES_PORT", 5432))
    database: str = field(default_factory=lambda: _env("POSTGRES_DB", "ecommerce"))
    user: str = field(default_factory=lambda: _env("POSTGRES_USER", "pipeline"))
    password: str = field(default_factory=lambda: _env("POSTGRES_PASSWORD", "pipeline"))

    def dsn(self) -> str:
        return (
            f"host={self.host} port={self.port} dbname={self.database} "
            f"user={self.user} password={self.password}"
        )


@dataclass(frozen=True)
class StreamingConfig:
    lake_path: str = field(default_factory=lambda: _env("LAKE_PATH", "./data/lake"))
    checkpoint_path: str = field(default_factory=lambda: _env("CHECKPOINT_PATH", "./data/checkpoints"))
    watermark_delay: str = field(default_factory=lambda: _env("WATERMARK_DELAY", "10 minutes"))
    revenue_window: str = field(default_factory=lambda: _env("REVENUE_WINDOW", "1 minute"))
    product_window: str = field(default_factory=lambda: _env("PRODUCT_WINDOW", "5 minutes"))
    session_gap: str = field(default_factory=lambda: _env("SESSION_GAP", "5 minutes"))
    trigger_interval: str = field(default_factory=lambda: _env("TRIGGER_INTERVAL", "30 seconds"))
    shuffle_partitions: int = field(default_factory=lambda: _env_int("SPARK_SHUFFLE_PARTITIONS", 4))


@dataclass(frozen=True)
class ProducerConfig:
    ticks_per_second: float = field(default_factory=lambda: _env_float("PRODUCER_TICKS_PER_SECOND", 10.0))
    new_sessions_per_second: float = field(
        default_factory=lambda: _env_float("PRODUCER_NEW_SESSIONS_PER_SECOND", 2.0)
    )
    late_event_ratio: float = field(default_factory=lambda: _env_float("PRODUCER_LATE_EVENT_RATIO", 0.02))
    duplicate_ratio: float = field(default_factory=lambda: _env_float("PRODUCER_DUPLICATE_RATIO", 0.01))
    malformed_ratio: float = field(default_factory=lambda: _env_float("PRODUCER_MALFORMED_RATIO", 0.005))
    seed: int | None = field(
        default_factory=lambda: int(os.environ["PRODUCER_SEED"]) if os.environ.get("PRODUCER_SEED") else None
    )
