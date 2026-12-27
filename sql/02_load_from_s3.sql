-- ============================================================================
-- Load Curated Parquet Data from Amazon S3 into Redshift
-- Replace <YOUR-BUCKET-NAME> and <YOUR-REDSHIFT-IAM-ROLE-ARN> before running.
-- ============================================================================

COPY analytics.fact_sales (
    order_id,
    order_date,
    customer_id,
    customer_name,
    product_id,
    product_name,
    category,
    region,
    quantity,
    unit_price,
    discount_pct,
    gross_amount,
    discount_amount,
    net_revenue,
    status,
    order_year,
    order_month,
    order_quarter,
    etl_processed_at
)
FROM 's3://<YOUR-BUCKET-NAME>/processed/sales/'
IAM_ROLE '<YOUR-REDSHIFT-IAM-ROLE-ARN>'
FORMAT AS PARQUET;

-- Verify row count after load
SELECT COUNT(*) AS loaded_rows,
       MIN(order_date) AS earliest_order,
       MAX(order_date) AS latest_order
FROM analytics.fact_sales;
