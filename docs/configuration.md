# Configuration

Pass --config gateway.example.json to serve or config validate. The JSON file controls the listener, metadata path, batch workers and limits, tenant token bucket and retention policy. Defaults apply to omitted fields. Explicit --listen and --metadata override file values.

Database settings come from CLICKHOUSE_ADDR, CLICKHOUSE_DATABASE, CLICKHOUSE_USER and CLICKHOUSE_PASSWORD. GATEWAY_LISTEN and GATEWAY_METADATA override file values. Explicit flags take precedence. Set GATEWAY_TLS_CERT and GATEWAY_TLS_KEY to enable HTTPS.

Set GATEWAY_PROFILE_LISTEN to a private address such as 127.0.0.1:6060 and GATEWAY_PROFILE_TOKEN to a secret of at least 32 bytes to enable the separate profiling listener. Requests require a bearer token. Keep this listener on a trusted network.

Set retention.hot_days, retention.total_days and retention.tiered in the configuration. Run gateway retention apply with migration credentials to change table TTLs. Tiered mode requires the ClickHouse hot_cold storage policy.
