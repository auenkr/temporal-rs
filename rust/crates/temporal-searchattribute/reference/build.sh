#!/bin/bash
# Builds the reference program from the pinned Go server plus the files in overlay/, without
# changing the submodule. Usage: build.sh <output>
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
go=$(cd "$here/../../../../go" && pwd)
cd "$here/overlay"
find . -name '*.go' -printf '%P\n' |
    jq -R . | jq -s --arg go "$go" --arg here "$here/overlay" \
    '{Replace: (map({key: "\($go)/\(.)", value: "\($here)/\(.)"}) | from_entries)}' > "$1.overlay.json"
cd "$go"
go build -overlay "$1.overlay.json" -o "$1" ./cmd/searchattributeref
