from __future__ import annotations

import json

import pytest

from ecom_pipeline.quality import (
    MALFORMED_JSON,
    RULE_NAMES,
    parse_event_time,
    validate_event,
    validate_payload,
)
from tests.helpers import event

VALID_CASES = [
    event("page_view", 0, quantity=None),
    event("add_to_cart", 1, quantity=2),
    event("checkout_start", 2, quantity=None),
    event("purchase", 3, order="o1"),
    # page views may carry no product price
    event("page_view", 4, price=None, quantity=None),
]

INVALID_CASES = [
    (event("purchase", 0, order=None), ["missing_order_id"]),
    (event("add_to_cart", 0, quantity=0), ["invalid_quantity"]),
    (event("add_to_cart", 0, quantity=None), ["invalid_quantity"]),
    (event("purchase", 0, order="o1", price=-5.0), ["negative_price"]),
    (event("purchase", 0, order="o1", price=None), ["missing_price"]),
    (event("add_to_cart", 0, product=None), ["missing_product_id"]),
    (event("page_view", 0, user=""), ["missing_user_id"]),
    (event("page_view", 0, session=None), ["missing_session_id"]),
    (event("add-to-cart", 0), ["invalid_event_type"]),
    (event("page_view", 0, event_time="yesterday at noon"), ["invalid_event_time"]),
    (event("page_view", 0, event_id=" "), ["missing_event_id"]),
    (
        event("purchase", 0, order=None, user=None, quantity=-1),
        ["missing_user_id", "invalid_quantity", "missing_order_id"],
    ),
]


@pytest.mark.parametrize("e", VALID_CASES)
def test_valid_events_pass(e):
    assert validate_event(e) == []


@pytest.mark.parametrize(("e", "expected"), INVALID_CASES)
def test_invalid_events_report_rules(e, expected):
    assert validate_event(e) == expected


@pytest.mark.parametrize("payload", ['{"event_id": "x"', "not json", "[1, 2]", "null"])
def test_malformed_payloads(payload):
    assert validate_payload(payload) == [MALFORMED_JSON]


def test_parse_event_time_variants():
    assert parse_event_time("2026-01-01T12:00:00.500Z").isoformat() == "2026-01-01T12:00:00.500000+00:00"
    assert parse_event_time("2026-01-01T14:00:00+02:00").hour == 12
    assert parse_event_time("2026-13-01T00:00:00Z") is None
    assert parse_event_time(None) is None


def test_rule_names_are_unique():
    assert len(RULE_NAMES) == len(set(RULE_NAMES))


def test_python_and_spark_rules_agree(spark):
    """The Spark implementation of every rule must flag exactly what the Python one does."""
    from ecom_pipeline.transformations import parse_events
    from tests.helpers import raw_df

    payloads = [json.dumps(e) for e in VALID_CASES] + [json.dumps(e) for e, _ in INVALID_CASES]
    payloads += ['{"event_id": "x"', "not json", "[1, 2]"]
    expected = [validate_payload(p) for p in payloads]

    df = parse_events(raw_df(spark, payloads))
    by_value = {r["raw_value"]: list(r["dq_errors"]) for r in df.select("raw_value", "dq_errors").collect()}
    actual = [by_value[p] for p in payloads]
    assert actual == expected
