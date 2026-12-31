# ClickHouse Event Gateway

A single Go service for authenticated event ingestion and bounded analytics over ClickHouse. Native inserts feed monthly MergeTree partitions and an incremental hourly count view.

![Live CLI and API showcase](docs/screenshots/overview.svg)

The capture shows a local gateway connected to ClickHouse. It demonstrates tenant and schema setup, a confirmed event insert, a tenant-scoped aggregate, schema validation, migration status and readiness. Bearer credentials are omitted.

## What it does

The gateway accepts JSON and NDJSON event batches over HTTP, validates events against tenant-owned schemas and writes confirmed batches through ClickHouse's native protocol. MergeTree tables retain raw events and materialized views provide incremental aggregates.

It is intended for teams that want ClickHouse-backed event analytics and can accept synchronous writes. It does not provide Kafka-style replay, a durable independent log or multi-consumer streaming.

## Verified workflow

The API was exercised against a local ClickHouse 26.8.70.13 instance. The screenshot contains actual CLI and HTTP output from that run.

![Ingestion, aggregation and validation responses](docs/screenshots/api-workflow.svg)

The ingest endpoint confirmed the event. The aggregate returned a count and numeric sum. An event with an unknown schema field received HTTP 422.

```mermaid
flowchart LR
 Client --> HTTP[HTTP authentication and validation]
 HTTP --> Limits[Admission and batching]
 Limits --> CH[ClickHouse events]
 CH --> MV[Hourly counts]
 Reader --> Query[Scoped queries]
 Query --> CH
 Query --> MV
```

## Quickstart

Requires Go 1.27.5, Docker Compose and OpenSSL. Run the commands in one shell so the generated database password remains available.

```bash
export CLICKHOUSE_USER=gateway
export CLICKHOUSE_PASSWORD="$(openssl rand -hex 32)"
docker compose up -d --wait clickhouse
go build -o gateway ./cmd/gateway
./gateway init
./gateway migrate up
./gateway tenant create acme
./gateway schema create --tenant acme --file examples/schema.json
export INGEST_TOKEN="$(./gateway token create --tenant acme --scope ingest)"
export READ_TOKEN="$(./gateway token create --tenant acme --scope read)"
./gateway serve --config gateway.example.json
```

With the ingest token exported, send an event using a current UTC timestamp.

```bash
curl -X POST http://127.0.0.1:8080/v1/events \
  -H "Authorization: Bearer $INGEST_TOKEN" -H 'Content-Type: application/json' \
  -d '{"event_id":"evt_1","stream":"product_analytics","event_type":"checkout","schema_version":1,"timestamp":"'"$(date -u +%Y-%m-%dT%H:%M:%SZ)"'","properties":{"amount":49.99}}'
```

```bash
curl http://127.0.0.1:8080/v1/aggregate \
  -H "Authorization: Bearer $READ_TOKEN" -H 'Content-Type: application/json' \
  -d '{"stream":"product_analytics","from":"2026-12-01T00:00:00Z","to":"2027-01-01T00:00:00Z","interval":"1d","metrics":[{"function":"count"}]}'
```

Query ranges are limited to 31 days.

## Operations

Set `CLICKHOUSE_ADDR`, `CLICKHOUSE_DATABASE`, `CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD` for the database. Set `GATEWAY_TLS_CERT` and `GATEWAY_TLS_KEY` for TLS. Restrict the listener and metrics at the network boundary. Run migrations with an account authorized for DDL. The routine account needs insert and select permissions.

`gateway.example.json` controls batching and admission. For optional R2 tiering see [retention](docs/retention-and-r2.md). The [systemd example](deployments/systemd/gateway.service) and Dockerfile provide deployment starting points.

## Verification and performance

Run `make check` and `make integration` with the Compose database running. A [local million-event run](benchmarks/reports/local.html) and its [environment](benchmarks/reports/local-environment.md) are published. The [benchmark generator](docs/benchmarks.md) writes measured results and an offline HTML report.

## Limitations

Acknowledgments follow successful database inserts. Interrupted responses can leave outcomes uncertain, and retries can duplicate events and counts. Metadata is a local atomic JSON file intended for one gateway instance; share neither writable metadata files nor independent copies between replicas. Schema and token changes are read on each request. A revoked token may finish a request already authorized.

This design suits teams that can accept synchronous ingestion and ClickHouse availability as part of the write path. It provides no independent durable log, replay service or multi-consumer streaming semantics.

See [architecture](docs/architecture.md), [API](docs/ingestion-api.md), [queries](docs/query-api.md), [storage](docs/storage-engine.md), [security](docs/security.md), [delivery](docs/delivery-guarantees.md), and [dependencies](docs/dependencies.md).

See [project status](docs/project-status.md) for operational limits and verification coverage.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and the [Code of Conduct](CODE_OF_CONDUCT.md).

## License & Custom Work

[![Hire me](https://img.shields.io/badge/Open%20to%20work-work%40withrana.com-brightgreen)](mailto:work@withrana.com) [![LinkedIn](https://img.shields.io/badge/LinkedIn-workwithrana-0A66C2?style=flat&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/workwithrana)
[![Upwork](https://img.shields.io/badge/Upwork-Hire%20Me-14A800?style=flat&logo=upwork&logoColor=white)](https://www.upwork.com/freelancers/~01bbcf6edb91a8df5f)
[![Contra](https://img.shields.io/badge/Contra-Hire%20Me-000000?style=flat)](https://contra.com/ranajahanzaib/)

**License:** MIT, see [LICENSE](LICENSE). Free for personal, academic, and commercial use.

**Author:** Rana Jahanzaib

**Need this built for your stack?** Email me what you’re working on: work@withrana.com
