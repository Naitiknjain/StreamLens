-- ════════════════════════════════════════════════════════════════════════════
-- StreamLens — PostgreSQL schema
--
-- Safe to run repeatedly: every object uses IF NOT EXISTS / CREATE OR REPLACE.
-- Applied automatically by the pipeline (database.initialise_schema) and can
-- also be run by hand:
--     psql -U postgres -d streamlens -f database/schema.sql
--
-- Design notes
-- • Source system IDs (DummyJSON product / user / cart ids) are used as the
--   primary keys of products, customers and orders.  DummyJSON is the system
--   of record, the ids are stable integers, and it keeps foreign keys between
--   the source entities trivial and verifiable.
-- • customers → addresses and customers → companies are one-to-one, enforced
--   by UNIQUE foreign keys, exactly as in the Task 2 model.  email / username
--   are indexed but intentionally NOT unique (Task 2 design decision: the
--   source does not guarantee it).
-- • "orders" are DummyJSON carts.  The source provides NO order date, so the
--   model has no order timestamp — only load/audit timestamps.
-- • order_items is keyed by (order_id, line_number): the source occasionally
--   lists the same product twice in one cart, and those lines are kept as
--   delivered rather than silently merged.
-- • CHECK constraints repeat the most important validation rules as a last
--   line of defence; the ETL validator catches these first and records why.
-- ════════════════════════════════════════════════════════════════════════════

-- ── Dimensions ──────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS categories (
    category_slug   VARCHAR(60)  PRIMARY KEY,               -- e.g. 'kitchen-accessories'
    category_name   VARCHAR(100) NOT NULL,                  -- e.g. 'Kitchen Accessories'
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS products (
    product_id              INTEGER       PRIMARY KEY,      -- DummyJSON product id
    sku                     VARCHAR(50),
    title                   VARCHAR(255)  NOT NULL,
    description             TEXT,
    category_slug           VARCHAR(60)   NOT NULL REFERENCES categories (category_slug),
    brand                   VARCHAR(100),                   -- NULL when the source has no brand
    price                   NUMERIC(12,2) NOT NULL CHECK (price > 0),
    discount_percentage     NUMERIC(5,2)  NOT NULL CHECK (discount_percentage BETWEEN 0 AND 100),
    final_price             NUMERIC(12,2) NOT NULL CHECK (final_price >= 0),   -- derived
    rating                  NUMERIC(3,2)  NOT NULL CHECK (rating BETWEEN 0 AND 5),
    rating_band             VARCHAR(20)   NOT NULL,                              -- derived
    stock                   INTEGER       NOT NULL CHECK (stock >= 0),
    stock_status            VARCHAR(20)   NOT NULL,                              -- derived
    availability_status     VARCHAR(30),                    -- as reported by the source
    minimum_order_quantity  INTEGER,
    review_count            INTEGER       NOT NULL DEFAULT 0,
    etl_run_id              VARCHAR(120)  NOT NULL,
    first_loaded_at         TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at              TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_products_category     ON products (category_slug);
CREATE INDEX IF NOT EXISTS idx_products_brand        ON products (brand);
CREATE INDEX IF NOT EXISTS idx_products_stock_status ON products (stock_status);

CREATE TABLE IF NOT EXISTS customers (
    customer_id     INTEGER      PRIMARY KEY,               -- DummyJSON user id
    first_name      VARCHAR(100) NOT NULL,
    last_name       VARCHAR(100) NOT NULL,
    full_name       VARCHAR(201) NOT NULL,                  -- derived
    username        VARCHAR(100),
    email           VARCHAR(255) NOT NULL,
    phone           VARCHAR(50),
    age             SMALLINT     CHECK (age BETWEEN 0 AND 120),
    age_group       VARCHAR(20),                            -- derived
    gender          VARCHAR(20),
    role            VARCHAR(30),
    etl_run_id      VARCHAR(120) NOT NULL,
    first_loaded_at TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_customers_email    ON customers (email);
CREATE INDEX IF NOT EXISTS idx_customers_username ON customers (username);

CREATE TABLE IF NOT EXISTS addresses (
    address_id   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id  INTEGER NOT NULL UNIQUE REFERENCES customers (customer_id) ON DELETE CASCADE,
    street       VARCHAR(255),
    city         VARCHAR(150),
    state        VARCHAR(100),
    state_code   VARCHAR(10),
    postal_code  VARCHAR(20),
    country      VARCHAR(100),
    latitude     NUMERIC(10,6) CHECK (latitude BETWEEN -90 AND 90),
    longitude    NUMERIC(10,6) CHECK (longitude BETWEEN -180 AND 180)
);

CREATE INDEX IF NOT EXISTS idx_addresses_state ON addresses (state);

CREATE TABLE IF NOT EXISTS companies (
    company_id    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id   INTEGER NOT NULL UNIQUE REFERENCES customers (customer_id) ON DELETE CASCADE,
    company_name  VARCHAR(255),
    department    VARCHAR(100),
    job_title     VARCHAR(150)
);

-- ── Facts ───────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS orders (
    order_id        INTEGER       PRIMARY KEY,              -- DummyJSON cart id
    customer_id     INTEGER       NOT NULL REFERENCES customers (customer_id),
    total_products  INTEGER       NOT NULL CHECK (total_products > 0),
    total_quantity  INTEGER       NOT NULL CHECK (total_quantity > 0),
    gross_amount    NUMERIC(14,2) NOT NULL CHECK (gross_amount >= 0),   -- before discounts
    net_amount      NUMERIC(14,2) NOT NULL CHECK (net_amount >= 0),     -- after discounts
    discount_amount NUMERIC(14,2) NOT NULL,                             -- derived
    discount_rate   NUMERIC(5,2)  NOT NULL,                             -- derived, percent
    etl_run_id      VARCHAR(120)  NOT NULL,
    first_loaded_at TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders (customer_id);

CREATE TABLE IF NOT EXISTS order_items (
    order_id            INTEGER       NOT NULL REFERENCES orders (order_id) ON DELETE CASCADE,
    line_number         SMALLINT      NOT NULL,
    product_id          INTEGER       NOT NULL REFERENCES products (product_id),
    product_title       VARCHAR(255),                       -- title as recorded on the cart
    quantity            INTEGER       NOT NULL CHECK (quantity > 0),
    unit_price          NUMERIC(12,2) NOT NULL CHECK (unit_price >= 0),
    discount_percentage NUMERIC(5,2)  NOT NULL CHECK (discount_percentage BETWEEN 0 AND 100),
    line_gross          NUMERIC(14,2) NOT NULL,
    line_net            NUMERIC(14,2) NOT NULL,
    line_discount       NUMERIC(14,2) NOT NULL,             -- derived
    PRIMARY KEY (order_id, line_number)
);

CREATE INDEX IF NOT EXISTS idx_order_items_product ON order_items (product_id);

-- ── Pipeline audit (from Task 3) ────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS etl_run_log (
    run_id          VARCHAR(120) PRIMARY KEY,
    trigger_type    VARCHAR(20)  NOT NULL DEFAULT 'manual',  -- 'airflow' | 'manual'
    raw_batch       VARCHAR(100),                            -- raw_data/<batch> consumed
    started_at      TIMESTAMPTZ  NOT NULL,
    completed_at    TIMESTAMPTZ,
    status          VARCHAR(20)  NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    total_extracted INTEGER      NOT NULL DEFAULT 0,
    total_valid     INTEGER      NOT NULL DEFAULT 0,
    total_rejected  INTEGER      NOT NULL DEFAULT 0,
    total_loaded    INTEGER      NOT NULL DEFAULT 0,
    entity_stats    JSONB,                                   -- per-entity counts
    error_message   TEXT
);

CREATE TABLE IF NOT EXISTS etl_rejected_records (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    etl_run_id       VARCHAR(120) NOT NULL,
    entity           VARCHAR(30)  NOT NULL,                  -- products | customers | orders | order_items
    source_id        VARCHAR(60),
    raw_batch        VARCHAR(100),
    record_data      JSONB,
    rejection_reason TEXT         NOT NULL,                  -- '; '-separated reason codes
    rejected_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_rejected_run ON etl_rejected_records (etl_run_id);

CREATE TABLE IF NOT EXISTS data_quality_results (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    etl_run_id     VARCHAR(120) NOT NULL,
    check_name     VARCHAR(80)  NOT NULL,
    severity       VARCHAR(10)  NOT NULL CHECK (severity IN ('critical', 'warning')),
    status         VARCHAR(10)  NOT NULL CHECK (status IN ('pass', 'fail')),
    observed_value NUMERIC,
    details        TEXT,
    checked_at     TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_dq_run ON data_quality_results (etl_run_id);

-- ── Analytics layer (refreshed by the Airflow `refresh_analytics` task) ─────

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_product_sales AS
SELECT
    p.product_id,
    p.title,
    p.category_slug,
    c.category_name,
    COALESCE(p.brand, 'Unbranded')                 AS brand,
    p.price,
    p.final_price,
    p.discount_percentage,
    p.rating,
    p.rating_band,
    p.stock,
    p.stock_status,
    COALESCE(SUM(oi.quantity), 0)                  AS units_sold,
    COUNT(DISTINCT oi.order_id)                    AS orders_count,
    COALESCE(SUM(oi.line_gross), 0)::NUMERIC(14,2) AS gross_revenue,
    COALESCE(SUM(oi.line_net), 0)::NUMERIC(14,2)   AS net_revenue,
    COALESCE(SUM(oi.line_discount), 0)::NUMERIC(14,2) AS discount_given
FROM products p
JOIN categories c        ON c.category_slug = p.category_slug
LEFT JOIN order_items oi ON oi.product_id = p.product_id
GROUP BY p.product_id, c.category_name;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_category_sales AS
SELECT
    ps.category_slug,
    ps.category_name,
    COUNT(*)                                          AS products_count,
    SUM(ps.units_sold)                                AS units_sold,
    SUM(ps.gross_revenue)::NUMERIC(14,2)              AS gross_revenue,
    SUM(ps.net_revenue)::NUMERIC(14,2)                AS net_revenue,
    SUM(ps.discount_given)::NUMERIC(14,2)             AS discount_given,
    ROUND(AVG(ps.rating), 2)                          AS avg_rating,
    ROUND(AVG(ps.discount_percentage), 2)             AS avg_discount_pct,
    COUNT(*) FILTER (WHERE ps.stock_status = 'Low Stock')    AS low_stock_products,
    COUNT(*) FILTER (WHERE ps.stock_status = 'Out of Stock') AS out_of_stock_products
FROM mv_product_sales ps
GROUP BY ps.category_slug, ps.category_name;

CREATE OR REPLACE VIEW v_etl_run_summary AS
SELECT
    run_id,
    trigger_type,
    raw_batch,
    started_at,
    completed_at,
    status,
    total_extracted,
    total_valid,
    total_rejected,
    total_loaded,
    ROUND(total_rejected::NUMERIC / NULLIF(total_extracted, 0) * 100, 2) AS rejection_rate_pct,
    EXTRACT(EPOCH FROM (completed_at - started_at))::INTEGER              AS duration_sec,
    error_message
FROM etl_run_log;
