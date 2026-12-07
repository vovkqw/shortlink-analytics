CREATE TABLE IF NOT EXISTS analytics.clicks
(
    event_id UUID,
    link_code LowCardinality(String),
    clicked_at DateTime64(3, 'UTC'),
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3),
    ip_hash String,
    user_agent String CODEC(ZSTD(3)),
    referer String CODEC(ZSTD(3)),
    device LowCardinality(String)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(clicked_at)
ORDER BY (link_code, clicked_at, event_id)
TTL toDateTime(clicked_at, 'UTC') + INTERVAL 180 DAY;
