# 001 — ClickHouse owns persistence

The gateway acknowledges confirmed native inserts and keeps its pending queue in memory. MergeTree provides columnar compression, sorted scans and TTL processing. Incremental views aggregate incoming blocks. This design trades independent replay and durable buffering for a smaller operational footprint.
