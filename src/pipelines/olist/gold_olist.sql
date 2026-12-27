-- Lakeflow Declarative Pipeline (DLT) Gold layer for the Olist domain.

CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.gold_olist_top_users
CLUSTER BY (user_rank)
COMMENT 'Top customers by delivered order count and total payment value (mirrors silver2golden_top_user).'
TBLPROPERTIES ('quality' = 'gold', 'domain' = 'olist')
AS
WITH order_payments AS (
    SELECT
        order_id,
        SUM(payment_value) AS total_payment_value
    FROM silver_olist_order_payments
    GROUP BY order_id
),
delivered_orders AS (
    SELECT
        c.customer_unique_id,
        COUNT(DISTINCT o.order_id) AS completed_order_count,
        ROUND(SUM(COALESCE(p.total_payment_value, 0)), 2) AS total_payment_value,
        MAX(o.order_purchase_timestamp) AS last_order_timestamp
    FROM silver_olist_orders o
    INNER JOIN silver_olist_customers c
        ON o.customer_id = c.customer_id
    LEFT JOIN order_payments p
        ON o.order_id = p.order_id
    WHERE o.order_status = 'delivered'
    GROUP BY c.customer_unique_id
)
SELECT
    customer_unique_id,
    completed_order_count,
    total_payment_value,
    last_order_timestamp,
    DENSE_RANK() OVER (
        ORDER BY completed_order_count DESC, total_payment_value DESC
    ) AS user_rank
FROM delivered_orders;

CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.gold_olist_daily_sales_by_category
CLUSTER BY (order_date, product_category_name_english)
COMMENT 'Daily order count, gross item revenue, freight value, and average review score by English product category.'
TBLPROPERTIES ('quality' = 'gold', 'domain' = 'olist')
AS
WITH order_reviews AS (
    SELECT
        order_id,
        AVG(review_score) AS avg_review_score
    FROM silver_olist_order_reviews
    GROUP BY order_id
)
SELECT
    CAST(o.order_purchase_timestamp AS DATE) AS order_date,
    COALESCE(p.product_category_name_english, 'unknown') AS product_category_name_english,
    COUNT(DISTINCT o.order_id) AS order_count,
    ROUND(SUM(oi.price), 2) AS gross_item_revenue,
    ROUND(SUM(oi.freight_value), 2) AS total_freight_value,
    ROUND(AVG(r.avg_review_score), 2) AS avg_review_score
FROM silver_olist_order_items oi
INNER JOIN silver_olist_orders o
    ON oi.order_id = o.order_id
LEFT JOIN silver_olist_products p
    ON oi.product_id = p.product_id
LEFT JOIN order_reviews r
    ON o.order_id = r.order_id
GROUP BY
    CAST(o.order_purchase_timestamp AS DATE),
    COALESCE(p.product_category_name_english, 'unknown');
