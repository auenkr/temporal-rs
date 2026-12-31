#!/usr/bin/env bash
# Install only the eval dependencies and test module into the Actions checkout.
set -euo pipefail
test "${GITHUB_ACTIONS:-}" = true
cd rust
history=crates/temporal-history
cp evals/elasticsearch_history.rs "$history/src/shard/tests/queues/elasticsearch_history.rs"
printf '\nmod elasticsearch_history;\n' >> "$history/src/shard/tests/queues.rs"
sed -i '/^\[dev-dependencies\]/a reqwest = { version = "0.13", default-features = false, features = ["rustls"] }\ntemporal-persistence-visibility = { path = "../temporal-persistence-visibility" }' "$history/Cargo.toml"
sed -i '/^name = "temporal-history"$/,/^]$/ {
 / "prost-types",/a\ "reqwest",
 / "temporal-persistence",/a\ "temporal-persistence-visibility",
}' Cargo.lock
# Use the acquired shard for transfer reads in the isolated lifecycle fixture.
workflow="$history/src/shard/tests/workflow_tasks.rs"
cat evals/elasticsearch_postgres.rs >> "$workflow"
sed -i 's/fn last_transfer(&self)/async fn last_transfer(\&self)/;s/self.host.store.tasks(Category::TRANSFER)/self.persisted(Category::TRANSFER).await/;s/self.last_transfer();/self.last_transfer().await;/' "$workflow"
cargo test --locked -p temporal-history --lib --no-run
