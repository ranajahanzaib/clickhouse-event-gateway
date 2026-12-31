# Troubleshooting

Check /healthz for process health and /readyz for database connectivity. Run gateway doctor with the same database environment as the service. For 429 responses inspect tenant rate and queue limits. For 503 responses inspect ClickHouse availability and reconcile uncertain inserts before retrying. Verify the schema version and token scope for validation failures.
