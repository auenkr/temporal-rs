#!/usr/bin/env bash
# Fails if rust/third_party/temporal-api is not the temporalio/api commit that go/go.mod's
# go.temporal.io/api version was generated from. Needs GH_TOKEN and a checked out submodule.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

version=$(awk '$1 == "go.temporal.io/api" { print $2 }' go/go.mod)
[ -n "$version" ] || { echo "go.temporal.io/api not found in go/go.mod" >&2; exit 1; }
# Pseudo-versions end in a commit prefix; releases are tags.
if [[ $version =~ -[0-9]+\.?[0-9]*-([0-9a-f]{12})$ || $version =~ \.[0-9]{14}-([0-9a-f]{12})$ ]]; then
  ref=${BASH_REMATCH[1]}
else
  ref=$version
fi
want=$(gh api "repos/temporalio/api-go/contents/proto/api?ref=$ref" --jq .sha)
got=$(git ls-tree HEAD rust/third_party/temporal-api | awk '{ print $3 }')
echo "go.temporal.io/api $version -> temporalio/api $want; submodule is $got"
[ "$want" = "$got" ]
