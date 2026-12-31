# Tenants

Create tenants and scoped tokens with the CLI. Every query includes the authenticated tenant as a bound parameter. Tokens can be revoked using their ID from token list. Use --expires-in 24h when creating a token to set an expiry.

Update a tenant with gateway tenant update ID --file policy.json. The file merges into the existing record. Supported fields include Name, Disabled, Streams, IngestRate, IngestBurst, QueryRate, QueryBurst and RetentionDays. Empty Streams permits all streams. Zero quota values use gateway defaults. RetentionDays limits late arrivals and, after gateway retention apply, adds a tenant-specific TTL to the shared tables. It must not exceed the global retention period.

Queued requests rotate between active tenants. Row and byte caps bound outstanding work per tenant. A request already authorized may finish after a token or tenant is disabled.
