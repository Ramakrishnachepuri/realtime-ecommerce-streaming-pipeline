"""Synthetic clickstream producer.

``SessionSimulator`` models concurrent shopping sessions that walk a funnel
(browse -> add to cart -> checkout -> purchase, with drop-off at every step) and emits
events in wall-clock order. It is pure Python and takes an explicit clock value, so it
is fully deterministic under a seed and unit-testable without Kafka.

To exercise the pipeline's robustness it can also inject, at configurable ratios:

* late events        - ``event_time`` shifted 1-15 minutes into the past (some fall
                       behind the 10-minute watermark and are dropped from aggregates)
* duplicates         - the same event sent twice (simulates producer retries upstream)
* malformed events   - broken JSON or rule violations (routed to quarantine by DQ checks)

``main()`` publishes to Kafka with an idempotent producer (``enable.idempotence=true``,
``acks=all``), keyed by ``session_id`` to preserve per-session ordering.
"""

from __future__ import annotations

import heapq
import itertools
import json
import logging
import random
import signal
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from faker import Faker

from ecom_pipeline.config import KafkaConfig, ProducerConfig
from ecom_pipeline.schemas import (
    ADD_TO_CART,
    CHECKOUT_START,
    PAGE_VIEW,
    PURCHASE,
    REMOVE_FROM_CART,
    SCHEMA_VERSION,
)

log = logging.getLogger("ecom_pipeline.producer")

CATEGORIES = ("electronics", "books", "home", "fashion", "sports", "beauty", "toys", "grocery")
DEVICES = ("mobile", "desktop", "tablet")
DEVICE_WEIGHTS = (0.6, 0.32, 0.08)

# Funnel probabilities (per session).
P_ADD_TO_CART = 0.45
P_CHECKOUT_GIVEN_CART = 0.6
P_PURCHASE_GIVEN_CHECKOUT = 0.75
P_REMOVE_ITEM = 0.15


@dataclass(frozen=True)
class Product:
    product_id: str
    category: str
    price: float


def build_catalog(rng: random.Random, size: int = 50) -> list[Product]:
    """Fixed catalog; prices are log-normal-ish so a few products dominate revenue."""
    catalog = []
    for i in range(size):
        price = round(min(max(rng.lognormvariate(3.4, 0.9), 2.0), 1500.0), 2)
        catalog.append(Product(f"p_{i:03d}", rng.choice(CATEGORIES), price))
    return catalog


def format_ts(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{ts.microsecond // 1000:03d}Z"


def plan_session(rng: random.Random, catalog: list[Product]) -> list[tuple[str, Product, int]]:
    """Return the ordered list of (event_type, product, quantity) one session will emit."""
    steps: list[tuple[str, Product, int]] = []
    popular = catalog[: max(1, len(catalog) // 5)]
    for _ in range(rng.randint(1, 6)):
        # 50% of views go to the top 20% of the catalog -> a realistic long tail.
        product = rng.choice(popular) if rng.random() < 0.5 else rng.choice(catalog)
        steps.append((PAGE_VIEW, product, 1))

    if rng.random() >= P_ADD_TO_CART:
        return steps

    viewed = [p for _, p, _ in steps]
    cart: list[tuple[Product, int]] = []
    for product in rng.sample(viewed, k=rng.randint(1, len(viewed))):
        qty = 1 if rng.random() < 0.8 else rng.randint(2, 3)
        cart.append((product, qty))
        steps.append((ADD_TO_CART, product, qty))

    if len(cart) > 1 and rng.random() < P_REMOVE_ITEM:
        removed = cart.pop(rng.randrange(len(cart)))
        steps.append((REMOVE_FROM_CART, removed[0], removed[1]))

    if rng.random() >= P_CHECKOUT_GIVEN_CART:
        return steps
    steps.append((CHECKOUT_START, cart[0][0], 1))

    if rng.random() < P_PURCHASE_GIVEN_CHECKOUT:
        steps.extend((PURCHASE, product, qty) for product, qty in cart)
    return steps


@dataclass(order=True)
class _Session:
    next_at: datetime
    seq: int
    session_id: str = field(compare=False)
    user_id: str = field(compare=False)
    device: str = field(compare=False)
    steps: list[tuple[str, Product, int]] = field(compare=False)
    order_id: str | None = field(default=None, compare=False)


class SessionSimulator:
    """Deterministic (under ``seed``) generator of interleaved session events."""

    def __init__(
        self,
        cfg: ProducerConfig | None = None,
        seed: int | None = None,
        catalog_size: int = 50,
        users: int = 2_000,
        max_think_seconds: float = 20.0,
    ) -> None:
        self.cfg = cfg or ProducerConfig()
        seed = seed if seed is not None else self.cfg.seed
        self.rng = random.Random(seed)
        self.fake = Faker()
        self.fake.seed_instance(seed)
        self.catalog = build_catalog(self.rng, catalog_size)
        self.user_ids = [f"u_{i:05d}" for i in range(users)]
        # Faker gives each synthetic user a stable home country.
        self.user_country = {u: self.fake.country_code() for u in self.user_ids}
        self.max_think_seconds = max_think_seconds
        self._active: list[_Session] = []
        self._seq = itertools.count()
        self._last_spawn: datetime | None = None

    def _uuid(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def _spawn(self, now: datetime) -> None:
        session = _Session(
            next_at=now,
            seq=next(self._seq),
            session_id=f"s_{self._uuid()[:12]}",
            user_id=self.rng.choice(self.user_ids),
            device=self.rng.choices(DEVICES, weights=DEVICE_WEIGHTS)[0],
            steps=plan_session(self.rng, self.catalog),
        )
        heapq.heappush(self._active, session)

    def _maybe_spawn(self, now: datetime) -> None:
        if self._last_spawn is None:
            self._last_spawn = now
            self._spawn(now)
            return
        elapsed = (now - self._last_spawn).total_seconds()
        expected = elapsed * self.cfg.new_sessions_per_second
        whole = int(expected)
        if self.rng.random() < expected - whole:
            whole += 1
        for _ in range(whole):
            self._spawn(now)
        if whole:
            self._last_spawn = now

    def _make_event(self, s: _Session, event_type: str, product: Product, qty: int, ts: datetime):
        event: dict[str, Any] = {
            "event_id": self._uuid(),
            "event_type": event_type,
            "event_time": format_ts(ts),
            "user_id": s.user_id,
            "session_id": s.session_id,
            "product_id": product.product_id,
            "category": product.category,
            "price": product.price,
            "quantity": qty,
            "order_id": None,
            "device": s.device,
            "country": self.user_country[s.user_id],
            "schema_version": SCHEMA_VERSION,
        }
        if event_type == PURCHASE:
            if s.order_id is None:
                s.order_id = f"o_{self._uuid()[:12]}"
            event["order_id"] = s.order_id
        if event_type in (PAGE_VIEW, CHECKOUT_START):
            event["quantity"] = None
        return event

    def step(self, now: datetime) -> list[dict[str, Any]]:
        """Advance the simulation to ``now`` and return the events due (as dicts)."""
        self._maybe_spawn(now)
        out: list[dict[str, Any]] = []
        while self._active and self._active[0].next_at <= now:
            s = heapq.heappop(self._active)
            event_type, product, qty = s.steps.pop(0)
            event_ts = s.next_at
            if self.rng.random() < self.cfg.late_event_ratio:
                event_ts -= timedelta(seconds=self.rng.uniform(60, 900))
            out.append(self._make_event(s, event_type, product, qty, event_ts))
            if s.steps:
                # purchases of one order happen together; other steps have think time
                delay = 0.05 if s.steps[0][0] == PURCHASE else self.rng.uniform(1, self.max_think_seconds)
                s.next_at = s.next_at + timedelta(seconds=delay)
                heapq.heappush(self._active, s)
        return out

    def corrupt(self, event: dict[str, Any]) -> dict[str, Any] | str:
        """Return a deliberately invalid version of ``event`` (dict) or a broken payload (str)."""
        kind = self.rng.choice(("bad_json", "no_user", "negative_price", "bad_type", "bad_time"))
        if kind == "bad_json":
            return json.dumps(event)[:-7]
        bad = dict(event)
        if kind == "no_user":
            bad["user_id"] = None
        elif kind == "negative_price":
            bad["price"] = -abs(bad["price"] or 1.0)
        elif kind == "bad_type":
            bad["event_type"] = "add-to-cart"
        else:
            bad["event_time"] = "yesterday at noon"
        return bad

    def messages(self, now: datetime) -> list[tuple[str, str]]:
        """Events due at ``now`` as (key, json_value) pairs, with fault injection applied."""
        out: list[tuple[str, str]] = []
        for event in self.step(now):
            key = event["session_id"]
            payload: dict[str, Any] | str = event
            if self.rng.random() < self.cfg.malformed_ratio:
                payload = self.corrupt(event)
            value = payload if isinstance(payload, str) else json.dumps(payload)
            out.append((key, value))
            if self.rng.random() < self.cfg.duplicate_ratio:
                out.append((key, value))
        return out


def main() -> None:  # pragma: no cover - needs a running Kafka broker
    from confluent_kafka import Producer

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    kafka_cfg, prod_cfg = KafkaConfig(), ProducerConfig()
    producer = Producer(
        {
            "bootstrap.servers": kafka_cfg.bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 20,
            "compression.type": "lz4",
            "client.id": "ecom-clickstream-producer",
        }
    )
    sim = SessionSimulator(prod_cfg)
    running = True

    def _stop(*_: Any) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    def _on_delivery(err, msg) -> None:
        if err is not None:
            log.error("delivery failed for key=%s: %s", msg.key(), err)

    sent = 0
    next_log = 1000
    tick = 1.0 / max(prod_cfg.ticks_per_second, 0.1)
    log.info("producing to %s/%s", kafka_cfg.bootstrap_servers, kafka_cfg.topic)
    while running:
        for key, value in sim.messages(datetime.now(timezone.utc)):
            producer.produce(kafka_cfg.topic, key=key, value=value, on_delivery=_on_delivery)
            sent += 1
        producer.poll(0)
        if sent >= next_log:
            log.info("sent %d messages", sent)
            next_log += 1000
        time.sleep(tick)
    log.info("flushing %d outstanding messages", len(producer))
    producer.flush(10)


if __name__ == "__main__":
    main()
