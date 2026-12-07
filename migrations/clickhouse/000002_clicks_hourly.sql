CREATE TABLE IF NOT EXISTS analytics.clicks_hourly
(
    link_code    LowCardinality(String),
    hour         DateTime('UTC'),
    clicks       UInt64,
    unique_state AggregateFunction(uniq, String)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(hour)
ORDER BY (link_code, hour)
TTL hour + INTERVAL 180 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.clicks_hourly_mv TO analytics.clicks_hourly AS
SELECT link_code, toStartOfHour(clicked_at) AS hour,
       count() AS clicks, uniqState(ip_hash) AS unique_state
FROM analytics.clicks
GROUP BY link_code, hour;
