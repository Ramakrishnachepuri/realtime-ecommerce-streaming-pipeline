from __future__ import annotations

import json
import random
from collections import Counter
from datetime import datetime, timedelta, timezone

from ecom_pipeline.config import ProducerConfig
from ecom_pipeline.producer import SessionSimulator, build_catalog, format_ts, plan_session
from ecom_pipeline.quality import parse_event_time, validate_event, validate_payload
from ecom_pipeline.schemas import ADD_TO_CART, EVENT_FIELDS, PAGE_VIEW, PURCHASE

START = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
CLEAN = ProducerConfig(
    late_event_ratio=0.0, duplicate_ratio=0.0, malformed_ratio=0.0, new_sessions_per_second=2.0
)


def _run(sim: SessionSimulator, seconds: int, tick_ms: int = 250):
    out = []
    clock = START
    for _ in range(seconds * 1000 // tick_ms):
        clock += timedelta(milliseconds=tick_ms)
        out.extend(sim.messages(clock))
    return out


def test_format_ts_roundtrip():
    t = datetime(2026, 1, 1, 12, 0, 1, 234567, tzinfo=timezone.utc)
    assert format_ts(t) == "2026-01-01T12:00:01.234Z"
    assert parse_event_time(format_ts(t)) == t.replace(microsecond=234000)


def test_session_plan_follows_funnel_order():
    rng = random.Random(7)
    catalog = build_catalog(rng)
    order = {PAGE_VIEW: 0, ADD_TO_CART: 1, "remove_from_cart": 2, "checkout_start": 3, PURCHASE: 4}
    for _ in range(500):
        steps = plan_session(rng, catalog)
        ranks = [order[t] for t, _, _ in steps]
        assert ranks == sorted(ranks)
        assert steps[0][0] == PAGE_VIEW
        if any(t == PURCHASE for t, _, _ in steps):
            assert any(t == "checkout_start" for t, _, _ in steps)


def test_clean_simulation_emits_only_valid_events():
    msgs = _run(SessionSimulator(CLEAN, seed=1), seconds=120)
    assert len(msgs) > 200
    for key, value in msgs:
        e = json.loads(value)
        assert tuple(e) == EVENT_FIELDS
        assert key == e["session_id"]
        assert validate_event(e) == [], e


def test_simulation_is_deterministic_under_seed():
    a = _run(SessionSimulator(CLEAN, seed=123), seconds=30)
    b = _run(SessionSimulator(CLEAN, seed=123), seconds=30)
    assert a == b


def test_purchases_share_one_order_id_per_session():
    orders = {}
    for _, value in _run(SessionSimulator(CLEAN, seed=5), seconds=300):
        e = json.loads(value)
        if e["event_type"] == PURCHASE:
            assert orders.setdefault(e["session_id"], e["order_id"]) == e["order_id"]
    assert orders, "expected at least one purchase in 5 simulated minutes"


def test_event_times_are_non_decreasing_without_late_injection():
    times = [
        parse_event_time(json.loads(v)["event_time"]) for _, v in _run(SessionSimulator(CLEAN, seed=9), 60)
    ]
    assert times == sorted(times)


def test_fault_injection_produces_late_duplicate_and_malformed_events():
    cfg = ProducerConfig(
        late_event_ratio=0.1, duplicate_ratio=0.1, malformed_ratio=0.1, new_sessions_per_second=2.0
    )
    msgs = _run(SessionSimulator(cfg, seed=3), seconds=300)
    values = [v for _, v in msgs]

    dupes = [v for v, c in Counter(values).items() if c > 1]
    assert dupes, "expected duplicated messages"

    errors = [validate_payload(v) for v in values]
    invalid = [e for e in errors if e]
    assert 0.03 < len(invalid) / len(values) < 0.2

    late = 0
    latest = START
    for v, err in zip(values, errors, strict=False):
        if err:
            continue
        t = parse_event_time(json.loads(v)["event_time"])
        if t < latest - timedelta(seconds=59):
            late += 1
        latest = max(latest, t)
    assert late > 0, "expected out-of-order (late) events"
