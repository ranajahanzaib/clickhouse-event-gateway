# Managed views

Create a versioned definition with Name, Tenant, Stream, Version, Interval, Dimensions and Metrics. Supported intervals are 1m, 1h and 1d. Dimensions are event_type or string properties. Metrics support count, sum, avg and approximate uniq. The CLI accepts definitions through --file.

```bash
gateway views create --file view.json
gateway views list
gateway views backfill --file view.json --from-time 2026-01-01T00:00:00Z --to-time 2026-02-01T00:00:00Z
```

Use the identical definition for backfills. They insert aggregate states directly into the target. Repeating or overlapping a backfill double-counts data. Coordinate a non-overlapping historical cutoff with ingestion before creating a view, accounting for late arrivals. Create a new version to replace a definition and validate its results before retiring the old version. Query the target with the appropriate Merge functions. The API automatically uses the built-in hourly count view for aligned hourly requests.
