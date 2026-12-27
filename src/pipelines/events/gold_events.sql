-- Lakeflow Declarative Pipeline (DLT) Gold layer for the Web Events domain.

CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.gold_web_events_hourly
CLUSTER BY (event_hour, event_type)
COMMENT 'Hourly event counts, unique users, and gross amount aggregated from valid Auto Loader events.'
TBLPROPERTIES ('quality' = 'gold', 'domain' = 'events')
AS
SELECT
    DATE_TRUNC('HOUR', event_ts) AS event_hour,
    COALESCE(event_type, 'unknown') AS event_type,
    COALESCE(device, 'unknown') AS device,
    COUNT(*) AS event_count,
    COUNT(DISTINCT user_id) AS unique_users,
    ROUND(SUM(COALESCE(amount_num, 0)), 2) AS total_amount
FROM silver_web_events_valid
GROUP BY
    DATE_TRUNC('HOUR', event_ts),
    COALESCE(event_type, 'unknown'),
    COALESCE(device, 'unknown');
