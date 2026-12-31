# Storage engine

Events use monthly partitions to bound partition count and support time-based retention. The sorting key starts with tenant and stream, followed by date, type, timestamp and ID. This favors tenant-scoped time scans. LowCardinality compresses repeated stream and type values. Payload JSON is stored as a ZSTD-compressed string to avoid physical DDL for each logical schema change.

The hourly view writes counts into SummingMergeTree. Queries sum counts because background merges are asynchronous. Inserts with duplicate IDs contribute again. Mutations and raw TTL deletion do not reverse view contributions. The view has its own TTL. No skipping indexes are enabled without workload evidence.
