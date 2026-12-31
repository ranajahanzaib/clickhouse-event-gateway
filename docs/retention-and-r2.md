# Retention and R2

The initial DDL deletes raw data and hourly counts after 365 days. TTL processing is asynchronous. Review existing tables and disk capacity before changing TTL.

For R2, configure the ClickHouse server with deployments/clickhouse/r2.xml.example. Set R2_S3_BUCKET_PREFIX_URL to the bucket URL including a dedicated deployment prefix and trailing slash. Set R2_ACCESS_KEY_ID and R2_SECRET_ACCESS_KEY in the server environment. Use a bucket-scoped read/write token. The [R2 S3 endpoint](https://developers.cloudflare.com/r2/get-started/s3/) uses region auto.

After validating the server policy and object access, set retention.tiered to true in the gateway configuration and run gateway retention apply with migration credentials. The SQL example in deployments/clickhouse/enable-tiering.sql illustrates the default policy. The hot volume is local and parts become eligible for movement after 14 days. Movement operates on parts and is asynchronous. Verify reads and system.parts disk names before relying on the tier. Live R2 integration has not been verified.

Keep ClickHouse metadata and back up both metadata and data using a tested backup procedure. Tiering alone does not protect against deletion, credential loss or corruption. Restore testing must include the object data and metadata.
