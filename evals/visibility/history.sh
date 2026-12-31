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
cargo test --locked -p temporal-history --lib --no-run
