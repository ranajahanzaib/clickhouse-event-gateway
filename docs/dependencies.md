# Dependencies

- Go 1.27.5 is listed in the [Go release history](https://go.dev/doc/devel/release#go1.27.5).
- clickhouse-go v2.52.0 is published in the [Go module proxy](https://proxy.golang.org/github.com/%21click%21house/clickhouse-go/v2/@v/v2.52.0.info). Transitive versions and checksums are recorded in go.mod and go.sum.
- ClickHouse 26.8.70.13 is published in the [upstream release](https://github.com/ClickHouse/ClickHouse/releases/tag/v26.8.70.13-lts).
- R2 exposes an [S3-compatible endpoint](https://developers.cloudflare.com/r2/get-started/s3/) with region auto. The example uses local ClickHouse metadata and S3 object storage. Live R2 compatibility has not been verified.

CI uses govulncheck v1.11.0, verified through the Go module proxy. The ClickHouse Docker image tag was checked against Docker Hub. Integration tests also support the native ClickHouse release.
