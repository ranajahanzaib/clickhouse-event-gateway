# Batching and admission

Workers combine requests until the row or byte threshold, flush interval, shutdown or an administrative flush. Outstanding input bytes and rows remain charged through insert completion. Tenant row and byte caps, token buckets and concurrency limits constrain individual tenants. Input byte accounting excludes Go object overhead, so leave heap headroom.

Set batch.adaptive to true for conservative adjustments based on occupancy, arrival rate, insert latency and failures. Repeated insert failures open a two-second circuit, followed by one probe. Keyed network failures receive up to two jittered retries. Unkeyed failures are surfaced without retry because outcomes may be uncertain.

Set GATEWAY_ADMIN_TOKEN to a secret of at least 32 bytes to enable POST /admin/flush. Authenticate with the bearer token. The endpoint signals workers to flush and returns immediately. Shutdown drains within the server deadline and cancels remaining inserts when the deadline expires.
