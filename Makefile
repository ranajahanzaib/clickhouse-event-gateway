.PHONY: test check build integration
test:
	go test ./...
check:
	test -z "$$(gofmt -l cmd internal benchmarks examples tests)"
	go vet ./...
	go test -race ./...
build:
	CGO_ENABLED=0 go build -trimpath -o dist/gateway ./cmd/gateway
integration:
	GATEWAY_INTEGRATION=1 go test -count=1 ./tests/integration
