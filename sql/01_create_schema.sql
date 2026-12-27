-- ============================================================================
-- Amazon Redshift Warehouse Schema
-- Creates the analytics schema and fact_sales table for curated Parquet data.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS analytics;

-- Drop & recreate for idempotent initial setup
DROP TABLE IF EXISTS analytics.fact_sales;

CREATE TABLE analytics.fact_sales (
    order_id          VARCHAR(32)     NOT NULL,
    order_date        DATE            NOT NULL,
    customer_id       VARCHAR(32)     NOT NULL,
    customer_name     VARCHAR(128)    NOT NULL,
    product_id        VARCHAR(32)     NOT NULL,
    product_name      VARCHAR(256)    NOT NULL,
    category          VARCHAR(64)     NOT NULL,
    region            VARCHAR(32)     NOT NULL,
    quantity          INTEGER         NOT NULL,
    unit_price        DOUBLE PRECISION NOT NULL,
    discount_pct      DOUBLE PRECISION NOT NULL,
    gross_amount      DOUBLE PRECISION NOT NULL,
    discount_amount   DOUBLE PRECISION NOT NULL,
    net_revenue       DOUBLE PRECISION NOT NULL,
    status            VARCHAR(32)     NOT NULL,
    order_year        INTEGER         NOT NULL,
    order_month       INTEGER         NOT NULL,
    order_quarter     INTEGER         NOT NULL,
    etl_processed_at  TIMESTAMP       NOT NULL,
    PRIMARY KEY (order_id)
)
DISTSTYLE KEY
DISTKEY (customer_id)
SORTKEY (order_date, region);
