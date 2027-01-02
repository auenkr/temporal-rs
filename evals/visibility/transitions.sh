#!/usr/bin/env bash
# One group of transition cases on its own disposable nodes and database.
set -euo pipefail
test "${GITHUB_ACTIONS:-}" = true
base=http://127.0.0.1:19200
export NODE_RESULTS="$PWD/results" PGPASSWORD=disposable
source evals/visibility/cluster.sh
start_first_node
start_second_node
sql() {
  psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -U postgres "$@"
}
sql -d postgres -c 'CREATE DATABASE partial_seed' -c 'CREATE DATABASE visibility_eval'
for part in partial_seed:temporal visibility_eval:visibility; do
  db=${part%:*} schema=go/schema/postgresql/v12/${part#*:}
  sql -q -d "$db" -f "$schema/schema.sql"
  version=$(ls -d "$schema"/versioned/v* | sort -V | tail -1)
  sql -d "$db" -c "CREATE TABLE schema_version (version_partition int, db_name text, curr_version text); INSERT INTO schema_version VALUES (0, '$db', '${version##*/v}')"
done
(cd rust && PARTIAL_SEED=1 RUST_MIN_STACK=16777216 cargo test --locked -p temporal-history --lib \
  shard::tests::queues::elasticsearch_history::seed_pending_visibility -- --exact --nocapture | tee ../results/partial-seed.log)
(cd rust && HANDOFF_DB=partial_seed RUST_MIN_STACK=16777216 cargo test --locked -p temporal-server --test startup \
  elasticsearch_service::prepare_partial_namespace -- --exact --nocapture 2>&1 | tee ../results/partial-namespace.log)
python3 -u evals/visibility/transitions.py "$1" 2>&1 | tee "results/transitions-$1.log"
