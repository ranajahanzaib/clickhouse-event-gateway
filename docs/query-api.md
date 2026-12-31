# Queries

Read tokens authorize GET /v1/streams, GET /v1/streams/{stream}/schema, GET /v1/usage and GET /v1/events. The events endpoint requires RFC3339 from and to parameters and a stream. Limit defaults to 100 and is capped at 1,000. Time ranges are limited to 31 days.

POST /v1/query and POST /v1/aggregate accept a stream, from, to, interval, group_by and metrics. Supported intervals are 1m, 1h and 1d. Count, sum, avg and approximate uniq are supported metrics and event_type and schema-declared string fields are supported groupings. Hour-aligned hourly queries use the hourly materialized view. Other queries read the raw table. Tenant identity is always supplied by authentication.

Sum and avg require a numeric schema field. Uniq requires a string field. The X-Next-Cursor response header can be passed as cursor on subsequent event requests. Identical timestamp and event ID pairs may share a cursor position.

GET /v1/events also accepts event_type, schema_version, property and value for approved string properties. Set format=ndjson for line-delimited output. Results are bounded by limit.
