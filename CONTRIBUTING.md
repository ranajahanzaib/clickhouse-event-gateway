# Contributing

Contributions are welcome. Please follow the [Code of Conduct](CODE_OF_CONDUCT.md).

## Development

Install Go 1.27.5 and Docker Compose. The [quickstart](README.md#quickstart) explains how to start ClickHouse.

```bash
make check
docker compose up -d --wait clickhouse
make integration
docker compose down
```

Integration tests use the local ClickHouse instance. Add tests for behavior changes and run the race detector when changing concurrency code.

## Changes

Open a pull request with a concise description of the problem, the approach and the verification performed. Use clear Conventional Commit messages. For bugs, include reproduction steps, expected behavior and relevant redacted logs.

Report vulnerabilities privately using the [security policy](SECURITY.md). Do not include credentials or private event payloads in issues, logs or pull requests.
