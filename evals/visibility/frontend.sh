#!/usr/bin/env bash
set -euo pipefail
test "${GITHUB_ACTIONS:-}" = true
# Install test-only server wiring into the disposable checkout.
cp evals/visibility/frontend.go.inc go/service/frontend/es_visibility_eval_test.go
printf '\nvar NewEvalManager = newVisibilityManagerImpl\n' >> go/common/persistence/visibility/visibility_manager_impl.go
cd rust
cargo build --locked -p temporal-server --bin temporal-server
if [[ -z "${TRANSITIONS:-}" ]]; then
  frontend=crates/temporal-frontend
  cp evals/elasticsearch_frontend.rs "$frontend/src/workflow_handler/tests/elasticsearch_frontend.rs"
  printf '\nmod elasticsearch_frontend;\n' >> "$frontend/src/workflow_handler/tests.rs"
  sed -i '/^\[dev-dependencies\]/a reqwest = { version = "0.13", default-features = false, features = ["rustls"] }' "$frontend/Cargo.toml"
  sed -i '/^name = "temporal-frontend"$/,/^]$/ {
 / "prost-types",/a\ "reqwest",
}' Cargo.lock
  cargo test --locked -p temporal-frontend --lib --no-run
fi
server=crates/temporal-server
cp evals/elasticsearch_service.rs "$server/tests/startup/elasticsearch_service.rs"
printf '\n#[path = "startup/elasticsearch_service.rs"]\nmod elasticsearch_service;\n' >> "$server/tests/startup.rs"
cargo test --locked -p temporal-server --test startup --no-run
