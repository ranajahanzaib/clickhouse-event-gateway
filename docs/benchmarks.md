# Benchmarks

The [local report](../benchmarks/reports/local.html) includes a measured million-event HTTP run and native insert baselines. Its [environment description](../benchmarks/reports/local-environment.md) records the workload and limitations.

## HTTP workload

Create a tenant with a version 1 schema named `benchmark` containing a numeric `value` field. Issue an ingest token and set GATEWAY_TOKEN in the environment.

```bash
go run ./benchmarks/generator -events 1000000 -batch 500 -commit "$(git rev-parse HEAD)"
```

The generator writes JSON and a standalone HTML report under benchmarks/reports. It measures end-to-end HTTP latency and confirmed throughput. Event counts of 10M and 100M are supported and can require substantial storage and time. Render existing results with `-report-only path.json`.

The gateway also provides a sequential workload through `gateway benchmark`. Use --events, --batch, --seed and --url to configure it. Native database baselines use --mode native-row or --mode native-batch with an explicit --tenant. These modes write directly to ClickHouse.

## Concurrent scenarios

The scenario runner accepts a JSON configuration and GATEWAY_TOKENS containing a JSON array of ingest tokens.

```bash
python3 benchmarks/scenarios/run.py benchmarks/scenarios/multi.json --events 1000000 --out /tmp/multi.json
```

Set GATEWAY_READ_TOKEN for concurrent query workloads. GATEWAY_PID and CLICKHOUSE_PID enable process CPU and RSS samples. The output includes sampled gateway metrics. Optional padding_bytes and high_cardinality require matching padding and key string fields in the schema.

Adaptive comparisons require batch.adaptive to be enabled in the gateway configuration. Slow-database, recovery and cold-tier scenarios require the corresponding controlled environment. Run these experiments on isolated infrastructure. Compare results only when hardware, database settings, workload and warm-up conditions are recorded.
