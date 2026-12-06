-- Gold tables written by the streaming job (idempotent upserts keyed on the PRIMARY KEY).
-- Kept to portable SQL so the same file also builds the SQLite database used in tests/demo.

CREATE TABLE IF NOT EXISTS revenue_per_minute (
    window_start   TIMESTAMPTZ    NOT NULL PRIMARY KEY,
    window_end     TIMESTAMPTZ    NOT NULL,
    revenue        NUMERIC(16, 2) NOT NULL,
    orders         BIGINT         NOT NULL,
    units          BIGINT         NOT NULL,
    line_items     BIGINT         NOT NULL,
    buyers         BIGINT         NOT NULL,
    updated_at     TIMESTAMPTZ    NOT NULL
);

CREATE TABLE IF NOT EXISTS product_activity_5m (
    window_start   TIMESTAMPTZ    NOT NULL,
    window_end     TIMESTAMPTZ    NOT NULL,
    product_id     TEXT           NOT NULL,
    category       TEXT,
    views          BIGINT         NOT NULL,
    cart_adds      BIGINT         NOT NULL,
    units_sold     BIGINT         NOT NULL,
    revenue        NUMERIC(16, 2) NOT NULL,
    updated_at     TIMESTAMPTZ    NOT NULL,
    PRIMARY KEY (window_start, product_id)
);

CREATE TABLE IF NOT EXISTS cart_sessions (
    session_id     TEXT           NOT NULL,
    user_id        TEXT           NOT NULL,
    session_start  TIMESTAMPTZ    NOT NULL,
    session_end    TIMESTAMPTZ    NOT NULL,
    device         TEXT,
    event_count    BIGINT         NOT NULL,
    cart_adds      BIGINT         NOT NULL,
    cart_value     NUMERIC(16, 2) NOT NULL,
    purchased      BOOLEAN        NOT NULL,
    abandoned      BOOLEAN        NOT NULL,
    updated_at     TIMESTAMPTZ    NOT NULL,
    PRIMARY KEY (session_id, session_start)
);

CREATE TABLE IF NOT EXISTS dq_batch_metrics (
    query_name       TEXT        NOT NULL,
    batch_id         BIGINT      NOT NULL,
    total_records    BIGINT      NOT NULL,
    valid_records    BIGINT      NOT NULL,
    invalid_records  BIGINT      NOT NULL,
    errors_by_rule   TEXT        NOT NULL,  -- JSON object {rule_name: count}
    updated_at       TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (query_name, batch_id)
);
