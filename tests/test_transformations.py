"""Business logic tests on static DataFrames (same code path as the streaming job)."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import pytest

from tests.helpers import event, raw_df

pytestmark = pytest.mark.spark


@pytest.fixture()
def tf():
    from ecom_pipeline import transformations

    return transformations


def _silver(spark, tf, payloads, watermark="10 minutes"):
    return tf.valid_events(tf.parse_events(raw_df(spark, payloads)), watermark)


def test_parse_events_types_and_flags(spark, tf):
    good = event("purchase", 5, order="o1", price=19.99, quantity=2)
    bad = event("purchase", 6, order=None)
    df = tf.parse_events(raw_df(spark, [good, bad, "{broken"]))
    rows = {r["raw_value"][:20]: r for r in df.collect()}
    assert len(rows) == 3

    g = next(r for r in df.collect() if r["event_id"] == good["event_id"])
    assert g["is_valid"] is True
    assert g["price"] == Decimal("19.99")
    assert g["quantity"] == 2
    assert g["event_ts"] == datetime(2026, 1, 1, 12, 0, 5)
    assert g["event_date"].isoformat() == "2026-01-01"

    b = next(r for r in df.collect() if r["event_id"] == bad["event_id"])
    assert b["is_valid"] is False and list(b["dq_errors"]) == ["missing_order_id"]

    broken = next(r for r in df.collect() if r["raw_value"] == "{broken")
    assert list(broken["dq_errors"]) == ["malformed_json"]


def test_valid_events_drops_invalid_and_duplicates(spark, tf):
    e1 = event("page_view", 0, quantity=None, event_id="dup")
    payloads = [e1, dict(e1), event("page_view", 1, quantity=None), event("page_view", 2, user=None)]
    silver = _silver(spark, tf, payloads)
    ids = sorted(r["event_id"] for r in silver.collect())
    assert len(ids) == 2
    assert ids.count("dup") == 1


def test_revenue_per_minute(spark, tf):
    payloads = [
        event("purchase", 10, order="o1", price=10.0, quantity=2, user="u1"),
        event("purchase", 10.05, order="o1", price=5.5, quantity=1, user="u1"),
        event("purchase", 50, order="o2", price=100.0, quantity=1, user="u2"),
        event("purchase", 70, order="o3", price=1.25, quantity=4, user="u1"),  # next minute
        event("add_to_cart", 20, price=999.0),  # not revenue
    ]
    out = tf.revenue_per_minute(_silver(spark, tf, payloads), "1 minute").orderBy("window_start").collect()
    assert [r["window_start"].strftime("%H:%M") for r in out] == ["12:00", "12:01"]
    first, second = out
    assert first["revenue"] == Decimal("125.50")
    assert (first["orders"], first["units"], first["line_items"], first["buyers"]) == (2, 4, 3, 2)
    assert second["revenue"] == Decimal("5.00")
    assert second["window_end"].strftime("%H:%M") == "12:02"


def test_product_activity_counts_funnel_per_product(spark, tf):
    payloads = [
        event("page_view", 1, product="p_a", quantity=None),
        event("page_view", 2, product="p_a", quantity=None, session="s2"),
        event("add_to_cart", 3, product="p_a", quantity=3, price=2.0),
        event("purchase", 4, product="p_a", quantity=2, price=2.0, order="o1"),
        event("page_view", 5, product="p_b", quantity=None),
        event("checkout_start", 6, product="p_a", quantity=None),  # ignored
        event("purchase", 400, product="p_a", quantity=1, price=2.0, order="o2"),  # next 5-min window
    ]
    out = tf.product_activity(_silver(spark, tf, payloads), "5 minutes")
    rows = {(r["window_start"].strftime("%H:%M"), r["product_id"]): r for r in out.collect()}
    a = rows[("12:00", "p_a")]
    assert (a["views"], a["cart_adds"], a["units_sold"], a["revenue"]) == (2, 3, 2, Decimal("4.00"))
    b = rows[("12:00", "p_b")]
    assert (b["views"], b["cart_adds"], b["units_sold"], b["revenue"]) == (1, 0, 0, Decimal("0.00"))
    assert rows[("12:05", "p_a")]["units_sold"] == 1


def test_cart_sessions_abandonment(spark, tf):
    payloads = [
        # s_buy: adds to cart then purchases -> not abandoned
        event("page_view", 0, session="s_buy", quantity=None),
        event("add_to_cart", 10, session="s_buy", price=20.0, quantity=1),
        event("purchase", 30, session="s_buy", price=20.0, quantity=1, order="o1"),
        # s_drop: adds to cart, never buys -> abandoned
        event("add_to_cart", 5, session="s_drop", user="u2", price=15.0, quantity=2),
        event("add_to_cart", 40, session="s_drop", user="u2", price=5.0, quantity=1),
        # s_browse: views only -> neither
        event("page_view", 3, session="s_browse", user="u3", quantity=None),
        # s_gap: two bursts 20 min apart -> two separate sessions with a 5 min gap
        event("add_to_cart", 0, session="s_gap", user="u4", price=1.0, quantity=1),
        event("purchase", 1200, session="s_gap", user="u4", price=1.0, quantity=1, order="o9"),
    ]
    out = tf.cart_sessions(_silver(spark, tf, payloads), "5 minutes").collect()
    by = {}
    for r in out:
        by.setdefault(r["session_id"], []).append(r)

    buy = by["s_buy"][0]
    assert (buy["purchased"], buy["abandoned"], buy["cart_adds"]) == (True, False, 1)

    drop = by["s_drop"][0]
    assert (drop["purchased"], drop["abandoned"], drop["cart_adds"]) == (False, True, 3)
    assert drop["cart_value"] == Decimal("35.00")
    # session window end = last event + gap
    assert drop["session_end"] == datetime(2026, 1, 1, 12, 5, 40)

    browse = by["s_browse"][0]
    assert (browse["cart_adds"], browse["abandoned"]) == (0, False)

    gap = sorted(by["s_gap"], key=lambda r: r["session_start"])
    assert len(gap) == 2
    assert gap[0]["abandoned"] is True and gap[1]["purchased"] is True


def test_dq_batch_summary(spark, tf):
    payloads = [
        event("purchase", 0, order=None),
        event("page_view", 1, user=None),
        "nope",
        event("page_view", 2),
    ]
    summary = {
        r["rule"]: r["count"] for r in tf.dq_batch_summary(tf.parse_events(raw_df(spark, payloads))).collect()
    }
    assert summary == {"missing_order_id": 1, "missing_user_id": 1, "malformed_json": 1}
