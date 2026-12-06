-- Serving views (PostgreSQL). Ranking / ratios are computed here because sort+limit and
-- multi-level aggregations are not supported on an unbounded Spark stream.

CREATE INDEX IF NOT EXISTS idx_product_activity_window ON product_activity_5m (window_start);
CREATE INDEX IF NOT EXISTS idx_cart_sessions_start ON cart_sessions (session_start);

-- Top 10 products by revenue in every 5-minute window.
CREATE OR REPLACE VIEW v_top_products_5m AS
SELECT *
FROM (
    SELECT
        window_start,
        window_end,
        product_id,
        category,
        units_sold,
        revenue,
        views,
        cart_adds,
        ROUND(units_sold::numeric / NULLIF(views, 0), 4) AS view_to_purchase_rate,
        ROW_NUMBER() OVER (PARTITION BY window_start ORDER BY revenue DESC, units_sold DESC, product_id) AS rank
    FROM product_activity_5m
) ranked
WHERE rank <= 10;

-- Cart-abandonment rate per hour (sessions bucketed by session start).
CREATE OR REPLACE VIEW v_cart_abandonment_hourly AS
SELECT
    date_trunc('hour', session_start)                                   AS hour,
    COUNT(*) FILTER (WHERE cart_adds > 0)                               AS sessions_with_cart,
    COUNT(*) FILTER (WHERE abandoned)                                   AS abandoned_sessions,
    ROUND(
        COUNT(*) FILTER (WHERE abandoned)::numeric
        / NULLIF(COUNT(*) FILTER (WHERE cart_adds > 0), 0), 4
    )                                                                   AS abandonment_rate,
    SUM(cart_value) FILTER (WHERE abandoned)                            AS abandoned_cart_value
FROM cart_sessions
GROUP BY 1;

-- Rolling data-quality health over the last hour of micro-batches.
CREATE OR REPLACE VIEW v_dq_last_hour AS
SELECT
    SUM(total_records)   AS total_records,
    SUM(invalid_records) AS invalid_records,
    ROUND(SUM(invalid_records)::numeric / NULLIF(SUM(total_records), 0), 4) AS invalid_ratio
FROM dq_batch_metrics
WHERE updated_at > now() - interval '1 hour';
