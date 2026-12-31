#!/usr/bin/env bash
set -euo pipefail
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
store=go/common/persistence/visibility/store/elasticsearch/visibility_store.go
# Compile the pinned pure functions without building the server or starting ES.
{
  cat evals/visibility/keys.go.inc
  sed -n -e 's/^[[:space:]]*delimiter = /const delimiter = /p' \
    -e '/^func GetDocID(/,/^}/p' -e '/^func GetVisibilityTaskKey(/,/^}/p' "$store"
  sed -n '/^func TruncateUTF8(/,/^}/p' go/common/util/strings.go
} | sed 's/util\.TruncateUTF8/TruncateUTF8/g' > "$tmp/oracle.go"
go run "$tmp/oracle.go" > "$tmp/keys"
cd rust
rustfmt --edition 2024 --check evals/elasticsearch_keys.rs
rustc --edition 2024 evals/elasticsearch_keys.rs -o "$tmp/check"
"$tmp/check" < "$tmp/keys"
wc -l "$tmp/keys"
