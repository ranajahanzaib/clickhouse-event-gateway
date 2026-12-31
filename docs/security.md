# Security

Tokens contain 256 bits of random data and are displayed once. Metadata stores SHA-256 digests. Read and ingest scopes are separate. Protect the metadata directory with filesystem permissions and back it up securely. The CLI uses a directory lock for metadata writes and atomic rename for updates. After a crash, verify no writer is active before removing a stale .lock directory.

Use TLS, restrict database access, protect environment secrets and place operational endpoints behind a firewall. The metadata file is a single-host control plane. Database credentials should be limited to the required operations.
