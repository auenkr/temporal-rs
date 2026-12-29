#!/usr/bin/env bash
# Run only against the empty PostgreSQL service in the isolated guard job.
set -euo pipefail
[[ "$GITHUB_ACTIONS" == true && "$SQL_HOST" == 127.0.0.1 && "$SQL_PORT" == 5432 ]]
[[ "$DBNAME" == temporal_worker_guard && "$VISIBILITY_DBNAME" == temporal_visibility_worker_guard ]]
[[ -x "$RUST_SERVER" && -s config/matrix.yaml ]]

assert_empty() {
  local counts
  counts=$(PGPASSWORD="$SQL_PASSWORD" psql -XAtq -v ON_ERROR_STOP=1 -h "$SQL_HOST" -p "$SQL_PORT" -U "$SQL_USER" -d "$DBNAME" -c '
    SELECT (SELECT count(*) FROM cluster_membership),
           (SELECT count(*) FROM namespaces),
           (SELECT count(*) FROM task_queues),
           (SELECT count(*) FROM task_queues_v2),
           (SELECT count(*) FROM tasks),
           (SELECT count(*) FROM executions),
           (SELECT count(*) FROM current_chasm_executions)')
  echo "membership|namespaces|queues|queues_v2|tasks|executions|chasm = $counts"
  [[ "$counts" == '0|0|0|0|0|0|0' ]]
}

reject() {
  local name=$1 expected=$2 code=0
  shift 2
  local log="$RESULTS/$name.log"
  timeout --kill-after=5s 30s env -i PATH="$PATH" HOME="$HOME" DB=postgres12 \
    POSTGRES_SEEDS="$SQL_HOST" DB_PORT="$SQL_PORT" POSTGRES_USER="$SQL_USER" POSTGRES_PWD="$SQL_PASSWORD" \
    DBNAME="$DBNAME" VISIBILITY_DBNAME="$VISIBILITY_DBNAME" NUM_HISTORY_SHARDS=4 \
    BIND_ON_IP=127.0.0.1 TEMPORAL_BROADCAST_ADDRESS=127.0.0.1 \
    DYNAMIC_CONFIG_FILE_PATH="$PWD/config/matrix.yaml" LOG_LEVEL=info "$@" \
    "$RUST_SERVER" --allow-no-auth start --service worker >"$log" 2>&1 || code=$?
  tail -n 3 "$log"
  [[ "$code" == 1 ]]
  grep -Fx -- "$expected" "$log"
  if grep -F 'Starting server for services' "$log"; then exit 1; fi
  assert_empty
  echo "PASS $name"
}

global=TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE
batch=TEMPORAL_WORKER_BATCH_NAMESPACE
prefix='Unable to create server. Error: '
invalid="${prefix}global worker requires a dedicated evals- namespace."
assert_empty
reject inactive-flags 'Unable to start server. Error: not implemented in the Rust server: worker' \
  "$global=" "$batch=" TEMPORAL_WORKER_NAMESPACE_REPLICATION=false TEMPORAL_WORKER_MIGRATION_COUNTS=1
reject system "$invalid" "$global=temporal-system"
reject system-with-scanner "$invalid" "$global=temporal-system" TEMPORAL_WORKER_SCANNER_EVAL=1
reject system-with-batch "$invalid" "$global=temporal-system" "$batch=evals-safe"
reject system-batch "${prefix}expected a dedicated non-system batch namespace." "$batch=temporal-system"
reject system-batch-with-global "${prefix}expected a dedicated non-system batch namespace." "$global=evals-safe" "$batch=temporal-system"
reject same-namespace "${prefix}global eval and batch workers require distinct namespaces." "$global=evals-safe" "$batch=evals-safe"
