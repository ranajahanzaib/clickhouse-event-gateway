# Release builds

Run scripts/release.sh to generate Linux, macOS and Windows binaries for AMD64 and ARM64 in dist. Linux artifacts are statically linked with CGO disabled. The script writes SHA-256 checksums, Go version, commit and a module inventory. The release script also produces an SPDX module inventory.
