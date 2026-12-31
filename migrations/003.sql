CREATE MATERIALIZED VIEW IF NOT EXISTS events_hourly TO counts_hourly AS
SELECT tenant, stream, event_type, toStartOfHour(timestamp) AS hour, count() AS n
FROM events GROUP BY tenant, stream, event_type, hour
