-- ============================================================================
-- Azure Synapse Dedicated SQL Pool — Schema & COPY INTO from ADLS Gen2 / Blob
-- Replace <STORAGE_ACCOUNT> before running.
-- ============================================================================

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'analytics')
    EXEC('CREATE SCHEMA analytics');
GO

IF OBJECT_ID('analytics.fact_sales', 'U') IS NOT NULL
    DROP TABLE analytics.fact_sales;
GO

CREATE TABLE analytics.fact_sales (
    order_id          VARCHAR(32)   NOT NULL,
    order_date        DATE          NOT NULL,
    customer_id       VARCHAR(32)   NOT NULL,
    customer_name     NVARCHAR(128) NOT NULL,
    product_id        VARCHAR(32)   NOT NULL,
    product_name      NVARCHAR(256) NOT NULL,
    category          NVARCHAR(64)  NOT NULL,
    region            NVARCHAR(32)  NOT NULL,
    quantity          INT           NOT NULL,
    unit_price        FLOAT         NOT NULL,
    discount_pct      FLOAT         NOT NULL,
    gross_amount      FLOAT         NOT NULL,
    discount_amount   FLOAT         NOT NULL,
    net_revenue       FLOAT         NOT NULL,
    status            VARCHAR(32)   NOT NULL,
    order_year        INT           NOT NULL,
    order_month       INT           NOT NULL,
    order_quarter     INT           NOT NULL,
    etl_processed_at  DATETIME2     NOT NULL
)
WITH (
    DISTRIBUTION = HASH(customer_id),
    CLUSTERED COLUMNSTORE INDEX
);
GO

-- Load curated Parquet files using Managed Identity (recommended)
COPY INTO analytics.fact_sales
FROM 'https://<STORAGE_ACCOUNT>.dfs.core.windows.net/processed/sales/*.parquet'
WITH (
    FILE_TYPE = 'PARQUET',
    CREDENTIAL = (IDENTITY = 'Managed Identity')
);
GO

-- Verify loaded row count
SELECT
    COUNT(*)         AS loaded_rows,
    MIN(order_date)  AS earliest_order,
    MAX(order_date)  AS latest_order
FROM analytics.fact_sales;
GO
