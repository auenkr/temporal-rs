#!/bin/bash
# Builds the reference program from the pinned Go server without changing the submodule: the files
# in overlay/ are added, and the sources of random values, IDs and time are replaced in copies of
# the files listed below. Usage: build.sh <output>
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
go=$(cd "$here/../../../go" && pwd)
patched="$1.patched"
rm -rf "$patched"

# patch <file> <sed expression>...
patch() {
    local file=$1
    shift
    mkdir -p "$patched/$(dirname "$file")"
    cp "$go/$file" "$patched/$file"
    for expression in "$@"; do
        cp "$patched/$file" "$patched/before"
        sed -i "$expression" "$patched/$file"
        if cmp -s "$patched/before" "$patched/$file"; then
            echo "$file: nothing matches $expression" >&2
            exit 1
        fi
    done
    rm -f "$patched/before"
}
rand='s#"math/rand"#rand "go.temporal.io/server/common/refsource"#'
uuid='s#"github.com/google/uuid"#uuid "go.temporal.io/server/common/refsource"#'
workflow=service/history/workflow
patch common/backoff/jitter.go "$rand"
patch common/backoff/retrypolicy.go 's#getJitterRand()\.Intn#refsource.Intn#' \
    's#"go.temporal.io/server/common/clock"#&\n"go.temporal.io/server/common/refsource"#'
patch $workflow/activity.go "$rand"
patch $workflow/retry.go "$uuid"
patch $workflow/mutable_state_rebuilder.go "$uuid"
patch $workflow/task_generator.go 's#time\.Now()#r.mutableState.Now()#'
# Choose one legal map traversal before task generation. This also fixes the
# order of nested replication equivalents without reordering assigned keys.
patch $workflow/mutable_state_util.go 's#"time"#"time"\n"maps"\n"slices"#' \
    's#for item := range inputs {#for _, item := range slices.Sorted(maps.Keys(inputs)) {#'
patch $workflow/mutable_state_impl.go "$rand" "$uuid" 's#time\.Now()#ms.timeSource.Now()#' \
    's#"slices"#"slices"\n"maps"#' \
    '/func .* ApplyWorkflowExecutionUnpausedEvent(/,/^}/s#for _, ai := range ms.GetPendingActivityInfos() {#for _, id := range slices.Sorted(maps.Keys(ms.GetPendingActivityInfos())) {\nai := ms.GetPendingActivityInfos()[id]#'

files() {
    (cd "$1" && find . -name '*.go' -printf '%P\n') |
        jq -R --arg go "$go" --arg from "$1" '{key: "\($go)/\(.)", value: "\($from)/\(.)"}'
}
{ files "$here/overlay"; files "$patched"; } | jq -s '{Replace: from_entries}' > "$1.overlay.json"
cd "$go"
go build -overlay "$1.overlay.json" -o "$1" ./cmd/historyref
