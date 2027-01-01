#!/usr/bin/env bash
# Install only the eval dependencies and test module into the Actions checkout.
set -euo pipefail
test "${GITHUB_ACTIONS:-}" = true
cd rust
history=crates/temporal-history
cp evals/elasticsearch_history.rs "$history/src/shard/tests/queues/elasticsearch_history.rs"
printf '\nmod elasticsearch_history;\n' >> "$history/src/shard/tests/queues.rs"
workflow="$history/src/shard/tests/workflow_tasks.rs"
cat evals/elasticsearch_postgres.rs >> "$workflow"
cp evals/elasticsearch_queue_errors.rs "$history/src/shard/tests/queues/elasticsearch_queue_errors.rs"
printf '\nmod elasticsearch_queue_errors;\n' >> "$history/src/shard/tests/queues.rs"
if [[ -n "${TRANSITIONS:-}" ]]; then exit; fi
RUST_MIN_STACK=16777216 cargo test --locked -p temporal-history --lib \
  shard::tests::queues::elasticsearch_queue_errors::visibility_joined_failures -- --exact --nocapture | tee ../results/queue-rust.log
grep '^visibility-' ../results/queue-rust.log >../results/queue-rust.txt
diff -u ../results/queue-go.txt ../results/queue-rust.txt
