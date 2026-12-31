# Ingestion

POST /v1/events accepts one JSON event. POST /v1/events/batch accepts an array. Either endpoint accepts newline-delimited JSON with an NDJSON content type. Gzip is supported through Content-Encoding. Compressed input is limited to 8 MiB and decoded input to 16 MiB. Requests are buffered within these bounds, with at most 10,000 events.

Send a bearer token with ingest scope. A 200 response contains the inserted count. Malformed input returns 400, invalid events 422, missing or invalid credentials 401, insufficient scope 403, oversized input 413 and admission rejection 429. Database errors return 503 with an uncertain-outcome warning. Retry rejected requests with backoff. Reconcile uncertain outcomes before retrying when duplicates matter.

Timestamp windows are configurable through limits.late_hours and limits.future_seconds. The defaults are 365 days and five minutes. Tenant retention can further restrict late arrivals.
