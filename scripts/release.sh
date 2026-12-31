#!/bin/sh
set -eu
mkdir -p dist
for target in linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64 windows/arm64; do
 os=${target%/*}; arch=${target#*/}; ext=""
 [ "$os" != windows ] || ext=".exe"
 CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build -trimpath -ldflags="-s -w" -o "dist/gateway-$os-$arch$ext" ./cmd/gateway
done
(cd dist && shasum -a 256 gateway-* > checksums.txt)
go version > dist/build-metadata.txt
git rev-parse HEAD >> dist/build-metadata.txt
go list -m -json all > dist/modules.json
python3 scripts/sbom.py < dist/modules.json > dist/sbom.spdx.json
