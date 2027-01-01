#!/usr/bin/env bash
# Run at checkout root in the isolated history retention Actions job.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${SQL_HOST:-} == 127.0.0.1 && ${SQL_PORT:-} == 5432 ]]
[[ $DBNAME == temporal_scanner_eval && $VISIBILITY_DBNAME == temporal_scanner_eval_visibility ]]
test "$(git -C go rev-parse HEAD)" = 6f1263af4e13f70502187053004d4680d582e043
export RETENTION_DIR="$RUNNER_TEMP/retention" GO_SCANNER="$RUNNER_TEMP/history.test"
mkdir -p "$RETENTION_DIR" bin
(cd rust && rustup toolchain install --no-self-update)
gofmt -w evals/worker/testdata/scanner_{transient,owner,cleanup_owner,tree_owner}_test.go
(cd rust && rustfmt --edition 2024 --config skip_children=true crates/temporal-worker/src/{global/isolation/scanner_age,scanner/history}.rs)
(cd rust && rustfmt --edition 2024 crates/temporal-worker/src/global/isolation/scanner_age/cleanup.rs)
git diff -- rust evals > "$RETENTION_DIR/format.patch"
fixture="$PWD/evals/worker/testdata/scanner_transient_test.go"
cd go
printf '{"Replace":{"%s":"%s"}}' "$PWD/service/worker/scanner/history/transient_test.go" "$fixture" > "$RUNNER_TEMP/scanner-overlay.json"
go test -tags disable_grpc_modules,test_dep -vet=off -overlay="$RUNNER_TEMP/scanner-overlay.json" -c -o "$GO_SCANNER" ./service/worker/scanner/history
exchange='^TestScavengerTestSuite$/^TestTransientHandoff$'
"$GO_SCANNER" -test.v -test.run "$exchange" | tee "$RETENTION_DIR/send.log"
grep -F -- '--- PASS: TestScavengerTestSuite/TestTransientHandoff' "$RETENTION_DIR/send.log"
cd ../rust
features=()
if [[ ${SCANNER_CLEANUP:-} == 1 ]]; then features=(--features batch-journal); fi
cargo test --locked -p temporal-worker "${features[@]}" --lib --no-run --message-format=json > "$RUNNER_TEMP/build.json" || {
    jq -r 'select(.reason=="compiler-message") | .message.rendered' "$RUNNER_TEMP/build.json"
    exit 1
}
RUST_SCANNER=$(jq -r 'select(.reason=="compiler-artifact" and .target.name=="temporal_worker" and .executable!=null) | .executable' "$RUNNER_TEMP/build.json")
export RUST_SCANNER
test -x "$RUST_SCANNER"
"$RUST_SCANNER" global::isolation::scanner_age:: scanner::history:: | tee "$RETENTION_DIR/scanner.log"
grep -F 'stale_cursor_cannot_skip_unaccounted_rows ... ok' "$RETENTION_DIR/scanner.log"
for round in 1 2; do
    "$RUST_SCANNER" --ignored --exact global::isolation::scanner_age::transient_handoff --nocapture | tee "$RETENTION_DIR/rust-$round.log"
    grep -F 'transient_handoff ... ok' "$RETENTION_DIR/rust-$round.log"
    for source in go-open rust-open go-closed rust-closed stale; do
        CHECKPOINT_SOURCE="$source" "$GO_SCANNER" -test.v -test.run "$exchange" | tee "$RETENTION_DIR/$source-$round.log"
        grep -F -- "$source -> Go inspected" "$RETENTION_DIR/$source-$round.log"
    done
done
cd ../go
go build -o "$GO_SERVER" ./cmd/server
go build -o "$SQL_TOOL" ./cmd/tools/sql
../evals/scripts/setup-postgres.sh "$DBNAME" "$VISIBILITY_DBNAME"
cd ../evals
cp worker/testdata/scanner_{owner,cleanup_owner,tree_owner}_test.go cmd/evals/
if [[ ${SCANNER_CLEANUP:-} == 1 ]]; then
    PGUSER=temporal PGPASSWORD=temporal psql -h 127.0.0.1 -d postgres -X -v ON_ERROR_STOP=1 -c 'CREATE DATABASE temporal_scanner_orphans'
fi
cases=4
if [[ ${SCANNER_TREE:-} == 1 ]]; then
    [[ ${SCANNER_CLEANUP:-} == 1 ]]
    "$SQL_TOOL" --db temporal_scanner_orphans setup-schema -v 0.0
    "$SQL_TOOL" --db temporal_scanner_orphans update-schema -d "$PWD/../go/schema/postgresql/v12/temporal/versioned"
    cases=8
    if [[ ${SCANNER_LATE_FORK:-} == 1 ]]; then cases=12; fi
fi
status=0
go test -mod=readonly -v -count=1 -timeout=5m -run '^TestIsolatedScannerOwners$' ./cmd/evals | tee "$RETENTION_DIR/live.log" || status=$?
if [[ ${SCANNER_CLEANUP:-} == 1 ]]; then
    for stage in committed receiver fresh; do
        test "$(grep -c "cleanup stage=$stage " "$RETENTION_DIR/live.log")" = "$cases"
        if [[ ${SCANNER_TREE:-} == 1 ]]; then
            test "$(grep -c "tree stage=$stage " "$RETENTION_DIR/live.log")" = "$cases"
        fi
    done
else
    test "$(grep -c 'recovered run=' "$RETENTION_DIR/live.log")" = 3
fi
exit "$status"
