# Backpressure

The batcher accounts for outstanding input bytes and rows through insert completion. Per-tenant row caps, concurrent request limits and token buckets constrain admission. Queued requests rotate between active tenants. Input byte accounting excludes Go object overhead, so reserve heap headroom.

When admission fails, clients receive 429 and Retry-After. After repeated database failures the circuit opens briefly and then allows a probe. Retry uncertain writes only with appropriate reconciliation or a stable idempotency key.
