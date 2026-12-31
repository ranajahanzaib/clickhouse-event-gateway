# Project status

The gateway supports native ingestion, tenant-scoped access, schema evolution, bounded batching, managed views and ClickHouse TTL policies.

## Operational limits

- The pending queue is in memory. Unacknowledged work can be lost on process termination.
- Metadata is stored on one host. Multiple independently writable gateway instances are unsupported.
- R2 tiering requires ClickHouse server configuration and bucket credentials. Live R2 movement and recovery have not been verified.
- View replacement and historical backfill require a coordinated cutoff to avoid double-counting.
- Docker Compose and hosted CI are provided for deployment and verification. Native ClickHouse integration tests cover inserts, isolation, aggregation, deduplication and connection loss.

## Performance evidence

The [local benchmark report](../benchmarks/reports/local.html) contains a measured HTTP run and native insert baselines. The [environment description](../benchmarks/reports/local-environment.md) describes its scope. Long-duration, 10M/100M-event and cold-tier results are not published.
