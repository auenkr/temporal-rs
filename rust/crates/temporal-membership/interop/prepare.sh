#!/usr/bin/env bash
# Copies the Temporal source tree, adds the Go side of the membership tests to it, and builds it.
# Usage: prepare.sh <temporal source> <work directory> <output binary>
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
source=$(cd "$1" && pwd)
mkdir -p "$2" "$(dirname "$3")"
work=$(cd "$2" && pwd)
output=$(cd "$(dirname "$3")" && pwd)/$(basename "$3")

rsync -a --exclude .git "$source/" "$work/temporal/"
mkdir "$work/temporal/cmd/ringnode"
cp "$here/ringnode.go.txt" "$work/temporal/cmd/ringnode/main.go"
cp "$here/monitor_export.go.txt" "$work/temporal/common/membership/ringpop/interop_export.go"
cp "$here/vectors.go.txt" "$work/temporal/common/membership/ringpop/interop_vectors.go"

# The pinned ringpop-go, plus one function that gives access to the membership checksum.
cd "$work/temporal"
go mod download github.com/temporalio/ringpop-go
module=$(go list -m -f '{{.Dir}}' github.com/temporalio/ringpop-go)
go list -m github.com/temporalio/ringpop-go github.com/temporalio/tchannel-go github.com/dgryski/go-farm
cp -r "$module" "$work/ringpop-go"
chmod -R u+w "$work/ringpop-go"
cp "$here/swim_export.go.txt" "$work/ringpop-go/swim/interop_export.go"
go mod edit -replace "github.com/temporalio/ringpop-go=$work/ringpop-go"
CGO_ENABLED=0 go build -o "$output" ./cmd/ringnode
