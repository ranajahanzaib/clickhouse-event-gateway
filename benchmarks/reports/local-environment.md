# Local benchmark environment

The accompanying local.json records a real sequential HTTP run of 1,000,000 events in batches of 500. No warm-up was excluded. Requests were sent over loopback to a native macOS gateway and ClickHouse 26.8.70.13 server on the same machine. Go 1.27.5, macOS 27.3, Apple M1 Max, 10 CPU cores, 64 GB RAM. Disk was the machine's local system volume. Disk hardware characteristics were not independently measured.

Gateway configuration used four workers, flush_rows 500, interval_ms 5, and default admission limits. ClickHouse used a minimal local configuration with a 16-thread background scheduling pool. No R2 tier was enabled. Seed 42 controlled the numeric value distribution. Timestamps used the current clock.

The commit field identifies the base revision. The measured source also included uncommitted implementation changes, so the revision alone does not reproduce the run. The run preceded the deduplication migrations and later query changes. A 1,000-event smoke run preceded it in the same database, so total table storage includes other data. CPU and memory timelines, isolated compression, concurrent workloads and cold-tier measurements were not collected. Results describe this environment only.

## Native baseline

The separate native-row.json and native-batch.json runs used the same machine and ClickHouse server, with 200 events per run. They bypassed HTTP and the gateway batch coordinator. The row run issued one native insert per event and the batch run issued one insert for all 200 events. These are short, single-run observations and include background database activity. They are not a production capacity estimate.
