-- Lakeflow Declarative Pipeline (DLT) Gold layer for the Superstore domain.

CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.gold_superstore_region_revenue
CLUSTER BY (order_date, region)
COMMENT 'Daily order counts, unique customers, and revenue aggregated by region and city.'
TBLPROPERTIES ('quality' = 'gold', 'domain' = 'superstore')
AS
SELECT
    COALESCE(b.region, c.region, 'UNKNOWN') AS region,
    COALESCE(b.city, c.city, 'UNKNOWN') AS city,
    CAST(o.order_date AS DATE) AS order_date,
    COUNT(DISTINCT o.order_id) AS order_count,
    COUNT(DISTINCT o.user_id) AS unique_customers,
    ROUND(SUM(o.total_basket), 2) AS total_revenue
FROM silver_superstore_orders o
LEFT JOIN silver_superstore_branches b
    ON o.branch_id = b.branch_id
LEFT JOIN silver_superstore_customers c
    ON o.user_id = c.user_id
GROUP BY
    COALESCE(b.region, c.region, 'UNKNOWN'),
    COALESCE(b.city, c.city, 'UNKNOWN'),
    CAST(o.order_date AS DATE);

CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.gold_superstore_top_customers
CLUSTER BY (customer_rank)
COMMENT 'Top Superstore customers ranked by order count and total spend.'
TBLPROPERTIES ('quality' = 'gold', 'domain' = 'superstore')
AS
WITH customer_metrics AS (
    SELECT
        o.user_id,
        COUNT(DISTINCT o.order_id) AS order_count,
        ROUND(SUM(o.total_basket), 2) AS total_spend,
        MAX(o.order_date) AS last_order_date
    FROM silver_superstore_orders o
    GROUP BY o.user_id
)
SELECT
    c.user_id,
    c.name_surname,
    c.region,
    c.city,
    m.order_count,
    m.total_spend,
    m.last_order_date,
    DENSE_RANK() OVER (ORDER BY m.order_count DESC, m.total_spend DESC) AS customer_rank
FROM customer_metrics m
LEFT JOIN silver_superstore_customers c
    ON m.user_id = c.user_id;

CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.gold_superstore_category_performance
CLUSTER BY (category_1, brand)
COMMENT 'Units sold and total revenue aggregated by top-level category and brand.'
TBLPROPERTIES ('quality' = 'gold', 'domain' = 'superstore')
AS
SELECT
    COALESCE(cat.category_1, 'UNKNOWN') AS category_1,
    COALESCE(cat.brand, 'UNKNOWN') AS brand,
    ROUND(SUM(od.amount), 2) AS total_units_sold,
    ROUND(SUM(od.total_price), 2) AS total_revenue,
    COUNT(DISTINCT od.order_id) AS order_count
FROM silver_superstore_order_details od
LEFT JOIN silver_superstore_categories cat
    ON od.item_id = cat.item_id
GROUP BY
    COALESCE(cat.category_1, 'UNKNOWN'),
    COALESCE(cat.brand, 'UNKNOWN');
