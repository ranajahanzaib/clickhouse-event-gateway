CREATE TABLE IF NOT EXISTS events (
 tenant String, stream LowCardinality(String), event_id String,
 event_type LowCardinality(String), schema_version UInt32,
 timestamp DateTime64(3, 'UTC'), ingested_at DateTime64(3, 'UTC') DEFAULT now64(3),
 payload String CODEC(ZSTD(3))
) ENGINE = MergeTree
PARTITION BY toYYYYMM(timestamp)
ORDER BY (tenant, stream, toDate(timestamp), event_type, timestamp, event_id)
TTL toDateTime(timestamp) + INTERVAL 365 DAY DELETE
