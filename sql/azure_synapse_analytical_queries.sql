-- ============================================================================
-- Azure Synapse Analytics (T-SQL) — Analytical SQL Queries
-- T-SQL equivalent of sql/03_analytical_queries.sql
-- ============================================================================

-- 1. Monthly Revenue & Month-over-Month (MoM) Growth %
WITH monthly_sales AS (
    SELECT
        DATEFROMPARTS(order_year, order_month, 1) AS month_start,
        COUNT(DISTINCT order_id)                  AS total_orders,
        SUM(quantity)                             AS units_sold,
        ROUND(SUM(gross_amount), 2)               AS gross_revenue,
        ROUND(SUM(discount_amount), 2)            AS total_discounts,
        ROUND(SUM(net_revenue), 2)                AS net_revenue
    FROM analytics.fact_sales
    WHERE status = 'COMPLETED'
    GROUP BY DATEFROMPARTS(order_year, order_month, 1)
)
SELECT
    month_start,
    total_orders,
    units_sold,
    gross_revenue,
    total_discounts,
    net_revenue,
    LAG(net_revenue) OVER (ORDER BY month_start) AS prev_month_revenue,
    ROUND(
        100.0 * (net_revenue - LAG(net_revenue) OVER (ORDER BY month_start))
        / NULLIF(LAG(net_revenue) OVER (ORDER BY month_start), 0),
        2
    ) AS mom_growth_pct
FROM monthly_sales
ORDER BY month_start;


-- 2. Top 5 Products by Net Revenue (with Rank & Revenue Share %)
WITH product_totals AS (
    SELECT
        product_id,
        product_name,
        category,
        SUM(quantity)              AS units_sold,
        ROUND(SUM(net_revenue), 2) AS net_revenue
    FROM analytics.fact_sales
    WHERE status = 'COMPLETED'
    GROUP BY product_id, product_name, category
)
SELECT TOP 5
    RANK() OVER (ORDER BY net_revenue DESC)                  AS revenue_rank,
    product_id,
    product_name,
    category,
    units_sold,
    net_revenue,
    ROUND(100.0 * net_revenue / SUM(net_revenue) OVER (), 2) AS pct_of_total_revenue
FROM product_totals
ORDER BY revenue_rank;


-- 3. Regional Performance & Average Order Value (AOV)
SELECT
    region,
    COUNT(DISTINCT order_id)                               AS completed_orders,
    COUNT(DISTINCT customer_id)                            AS unique_customers,
    ROUND(SUM(net_revenue), 2)                             AS total_net_revenue,
    ROUND(SUM(net_revenue) / COUNT(DISTINCT order_id), 2)  AS avg_order_value,
    ROUND(AVG(discount_pct), 2)                            AS avg_discount_pct
FROM analytics.fact_sales
WHERE status = 'COMPLETED'
GROUP BY region
ORDER BY total_net_revenue DESC;


-- 4. Customer Lifetime Spend & Tier Segmentation
WITH customer_spend AS (
    SELECT
        customer_id,
        customer_name,
        COUNT(DISTINCT order_id)   AS order_count,
        ROUND(SUM(net_revenue), 2) AS lifetime_spend,
        MAX(order_date)            AS last_order_date
    FROM analytics.fact_sales
    WHERE status = 'COMPLETED'
    GROUP BY customer_id, customer_name
)
SELECT TOP 10
    customer_id,
    customer_name,
    order_count,
    lifetime_spend,
    last_order_date,
    CASE
        WHEN lifetime_spend >= 850 THEN 'VIP'
        WHEN lifetime_spend >= 700 THEN 'Regular'
        ELSE 'Occasional'
    END AS customer_tier
FROM customer_spend
ORDER BY lifetime_spend DESC;


-- 5. Cancellation & Return Rate by Category
SELECT
    category,
    COUNT(*)                                                              AS total_orders,
    SUM(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END)                 AS completed_orders,
    SUM(CASE WHEN status IN ('CANCELLED', 'RETURNED') THEN 1 ELSE 0 END)  AS lost_orders,
    ROUND(
        100.0 * SUM(CASE WHEN status IN ('CANCELLED', 'RETURNED') THEN 1 ELSE 0 END)
        / NULLIF(COUNT(*), 0),
        2
    ) AS cancel_return_rate_pct
FROM analytics.fact_sales
GROUP BY category
ORDER BY cancel_return_rate_pct DESC;
