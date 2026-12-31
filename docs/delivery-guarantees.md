# Delivery guarantees

Success means ClickHouse confirmed the insert. A lost connection, cancellation or process failure can occur after ClickHouse accepted data and before the client received confirmation. Such outcomes are indeterminate. Retrying may insert duplicates. Event IDs are stored for reconciliation and are not unique constraints.

Unkeyed requests disable insert deduplication. No exactly-once guarantee is made. Incremental counts include each inserted row, including duplicates. A crash can lose queued requests that have not been acknowledged.

An optional Idempotency-Key header isolates the request into its own insert. ClickHouse deduplicates keyed inserts using a tenant-scoped hash of the key. The same key must always refer to the same request body. The raw and hourly target tables each retain up to 1,000 block identifiers, shared across tenants, so this is a count-based window rather than a time guarantee. A real ClickHouse integration test verifies a repeated single-block insert and its hourly count. Window eviction, server data loss and changed block boundaries can defeat deduplication. This is not an exactly-once guarantee.
