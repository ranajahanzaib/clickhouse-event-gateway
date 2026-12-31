CREATE TABLE IF NOT EXISTS counts_hourly (
 tenant String, stream LowCardinality(String), event_type LowCardinality(String),
 hour DateTime('UTC'), n UInt64
) ENGINE = SummingMergeTree
PARTITION BY toYYYYMM(hour)
ORDER BY (tenant, stream, hour, event_type)
TTL hour + INTERVAL 365 DAY DELETE
