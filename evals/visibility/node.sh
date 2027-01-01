#!/usr/bin/env bash
# Only for the isolated GitHub-hosted comparison job.
set -euo pipefail
test "${GITHUB_ACTIONS:-}" = true
base=http://127.0.0.1:19200
image=elasticsearch:8.5.0
if ! docker pull "$image"; then
  image=docker.elastic.co/elasticsearch/elasticsearch:8.5.0
  docker pull "$image"
fi
node=$(docker run -d -p 127.0.0.1:19200:9200 \
  -e discovery.type=single-node -e xpack.security.enabled=false \
  -e ingest.geoip.downloader.enabled=false -e 'ES_JAVA_OPTS=-Xms1g -Xmx1g' \
  -e cluster.routing.allocation.disk.watermark.low=512mb \
  -e cluster.routing.allocation.disk.watermark.high=256mb \
  -e cluster.routing.allocation.disk.watermark.flood_stage=128mb "$image")
cleanup_node() {
  local exit_status=$?
  if [[ -n "${frontend_pid:-}" ]]; then touch results/frontend.stop; fi
  if [[ $exit_status != 0 ]]; then docker logs --tail 80 "$node" || true; fi
  if [[ -n "${second_node:-}" ]]; then docker rm -fv "$second_node" >/dev/null; fi
  docker rm -fv "$node" >/dev/null
}
trap cleanup_node EXIT
for attempt in {1..90}; do
  if curl -fs --max-time 3 "$base/_cluster/health?wait_for_status=yellow&timeout=1s" | jq -e '.timed_out == false' >/dev/null; then break; fi
  sleep 2
done
curl -fsS "$base/" | tee results/node-version.json | jq -e '.version.number == "8.5.0"'
curl -fsS -X PUT "$base/_template/temporal_eval" -H 'Content-Type: application/json' \
  --data-binary @go/schema/elasticsearch/visibility/index_template_v7.json | jq -e '.acknowledged'
for mode in go rust go_rust rust_go; do
  index="temporal_visibility_v1_eval_$mode"
  curl -fsS -X PUT "$base/$index" | jq -e '.acknowledged'
  curl -fsS "$base/$index/_mapping" | jq -e --arg index "$index" '.[$index].mappings.properties.HistoryLength.type == "long"'
done

export RUST_NODE_EVAL="$PWD/rust/target/debug/examples/elasticsearch_node"
export NODE_RESULTS="$PWD/results"
pkg=common/persistence/visibility/store/elasticsearch
cp evals/visibility/node.go.inc "go/$pkg/node_eval_test.go"
(cd go && go test -timeout 180s -tags disable_grpc_modules,test_dep -vet=off -count=1 -v -run '^TestVisibilityNode$' "./$pkg")
test "$(wc -l < results/node.jsonl)" -eq 40
curl -fsS -X POST "$base/temporal_visibility_v1_eval_*/_refresh" | jq -e '._shards.failed == 0'
curl -fsS "$base/temporal_visibility_v1_eval_*/_count" | jq -e '.count == 0 and ._shards.failed == 0'

for language in go rust; do
  curl -fsS -X PUT "$base/temporal_visibility_v1_eval_history_$language" -H 'Content-Type: application/json' --data-binary '{"mappings":{"properties":{"Keyword01":{"type":"keyword"}}}}' | jq -e '.acknowledged'
done
compare_frontends() {
  local label=$1
  (cd rust && exec env RUST_MIN_STACK=16777216 timeout 420 cargo test --locked -p temporal-frontend --lib \
    workflow_handler::tests::elasticsearch_frontend::serve_visibility -- --exact --nocapture) >results/${label}-rust.log 2>&1 &
  frontend_pid=$!
  for _ in {1..120}; do
    if [[ -s results/frontend.addr ]]; then break; fi
    if ! kill -0 "$frontend_pid"; then cat results/${label}-rust.log; exit 1; fi
    sleep 1
  done
  test -s results/frontend.addr
  export RUST_FRONTEND="$(cat results/frontend.addr)"
  (cd go && go test -timeout 240s -tags disable_grpc_modules,test_dep -vet=off -count=1 -v \
    -run '^TestVisibilityFrontendParity$' ./service/frontend | tee ../results/${label}-go.log)
  touch results/frontend.stop
  wait "$frontend_pid"
  grep -F 'PASS: TestVisibilityFrontendParity' results/${label}-go.log
  unset frontend_pid
  mv results/frontend.addr "results/$label.addr.done"
  mv results/frontend.stop "results/$label.stop.done"
}
# Stop the first History process with unconsumed tasks in the pinned Temporal schema.
pg_history() {
  PGPASSWORD=disposable psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -U postgres -d history_eval "$@"
}
cp evals/visibility/dual.go.inc go/common/persistence/visibility/dual_eval_test.go
(cd go && go test -timeout 60s -tags disable_grpc_modules,test_dep -vet=off -count=1 -v \
  -run '^TestHistoryDual(Replay|Errors|LiveMode|ShadowDeadlines)$' ./common/persistence/visibility | tee ../results/dual-go.log)
grep -F 'PASS: TestHistoryDualReplay' results/dual-go.log
grep '^dual-case ' results/dual-go.log >results/dual-go.txt
grep '^dual-case ' results/dual-rust.log >results/dual-rust.txt
test "$(wc -l <results/dual-go.txt)" -eq 8
diff -u results/dual-go.txt results/dual-rust.txt
for trace in mode:7 shadow:5; do
  for language in go rust; do
    grep "^${trace%:*}-case " results/dual-$language.log >results/${trace%:*}-$language.txt
  done
  test "$(wc -l <results/${trace%:*}-go.txt)" -eq "${trace#*:}"
  diff -u results/${trace%:*}-{go,rust}.txt
done
pg_history -c 'CREATE DATABASE visibility_eval'
pg_primary() {
  PGPASSWORD=disposable psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -U postgres -d visibility_eval "$@"
}
pg_primary -q -f go/schema/postgresql/v12/visibility/schema.sql
visibility_version=$(ls -d go/schema/postgresql/v12/visibility/versioned/v* | sort -V | tail -1)
pg_primary -c "CREATE TABLE schema_version (version_partition int, db_name text, curr_version text); INSERT INTO schema_version VALUES (0, 'visibility_eval', '${visibility_version##*/v}')"
pg_history -q -f go/schema/postgresql/v12/temporal/schema.sql
schema_version=$(ls -d go/schema/postgresql/v12/temporal/versioned/v* | sort -V | tail -1)
pg_history -c "CREATE TABLE schema_version (version_partition int, db_name text, curr_version text); INSERT INTO schema_version VALUES (0, 'history_eval', '${schema_version##*/v}')"
pg_history -c 'CREATE DATABASE partial_seed TEMPLATE history_eval'
PGPASSWORD=disposable psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -U postgres -d partial_seed -c "UPDATE schema_version SET db_name='partial_seed'"
(cd rust && PARTIAL_SEED=1 RUST_MIN_STACK=16777216 cargo test --locked -p temporal-history --lib \
  shard::tests::queues::elasticsearch_history::seed_pending_visibility -- --exact --nocapture | tee ../results/partial-seed.log)
(cd rust && RUST_MIN_STACK=16777216 cargo test --locked -p temporal-history --lib \
  shard::tests::queues::elasticsearch_history::seed_pending_visibility -- --exact --nocapture | tee ../results/history-seed.log)
pg_history -Atc 'SELECT task_id FROM visibility_tasks WHERE shard_id=1 ORDER BY task_id' >results/pending.ids
test "$(wc -l <results/pending.ids)" -eq 2
seed_range=$(pg_history -Atc 'SELECT range_id FROM shards WHERE shard_id=1')
curl -fsS "$base/temporal_visibility_v1_eval_history_rust/_count" | jq -e '.count == 0'
# Real transport failure. Keep the same container and index across the restart.
docker stop "$node"
# A PostgreSQL sequence survives rollback, proving rejected inserts reached SQL.
pg_primary <<'SQL'
CREATE SEQUENCE rejected_writes;
CREATE FUNCTION reject_visibility() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM nextval('rejected_writes');
  RAISE EXCEPTION 'visibility primary unavailable';
END;
$$;
CREATE TRIGGER reject_visibility BEFORE INSERT ON executions_visibility
FOR EACH ROW EXECUTE FUNCTION reject_visibility();
SQL
(cd rust && BOTH_STORES_DOWN=1 RUST_MIN_STACK=16777216 cargo test --locked -p temporal-server --test startup \
  elasticsearch_service::unavailable -- --exact --nocapture 2>&1 | tee ../results/history-both-down.log)
grep -F 'all tasks retained' results/history-both-down.log
test "$(pg_primary -Atc 'SELECT last_value FROM rejected_writes')" -ge 2
test "$(pg_primary -Atc 'SELECT count(*) FROM executions_visibility')" -eq 0
pg_history -Atc 'SELECT task_id FROM visibility_tasks WHERE shard_id=1 ORDER BY task_id' | diff -u results/pending.ids -
both_range=$(pg_history -Atc 'SELECT range_id FROM shards WHERE shard_id=1')
test "$both_range" -gt "$seed_range"
(cd rust && HANDOFF_DB=partial_seed RUST_MIN_STACK=16777216 cargo test --locked -p temporal-server --test startup \
  elasticsearch_service::prepare_partial_namespace -- --exact --nocapture 2>&1 | tee ../results/partial-namespace.log)
pg_primary -c 'DROP TRIGGER reject_visibility ON executions_visibility'

(cd rust && RUST_MIN_STACK=16777216 cargo test --locked -p temporal-server --test startup \
  elasticsearch_service::unavailable -- --exact --nocapture 2>&1 | tee ../results/history-outage.log)
grep -F 'all tasks retained' results/history-outage.log
pg_primary -Atc 'SELECT _version FROM executions_visibility WHERE status=1 ORDER BY _version' >results/primary.ids
diff -u results/pending.ids results/primary.ids
pg_history -Atc 'SELECT task_id FROM visibility_tasks WHERE shard_id=1 ORDER BY task_id' | diff -u results/pending.ids -
outage_range=$(pg_history -Atc 'SELECT range_id FROM shards WHERE shard_id=1')
test "$outage_range" -gt "$both_range"
docker start "$node"
for attempt in {1..90}; do
  if curl -fs --max-time 3 "$base/_cluster/health?wait_for_status=yellow&timeout=1s" | jq -e '.timed_out == false' >/dev/null; then break; fi
  sleep 2
done
curl -fsS "$base/temporal_visibility_v1_eval_history_rust/_count" | jq -e '.count == 0'
# Disposable CA and loopback TLS identities. No key material in artifacts.
(
  cd "$RUNNER_TEMP"
  umask 077
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=visibility-test-ca -keyout ca.key -out ca.pem
  for name in trusted untrusted wrongname client; do
    openssl req -new -newkey rsa:2048 -nodes -subj /CN=localhost -keyout "$name.key" -out "$name.csr"
    signer=(-CA ca.pem -CAkey ca.key -CAcreateserial)
    if [[ "$name" == untrusted ]]; then signer=(-signkey "$name.key"); fi
    usage='subjectAltName=DNS:visibility.test\nextendedKeyUsage=serverAuth'
    if [[ "$name" == wrongname ]]; then usage='subjectAltName=DNS:wrong.test\nextendedKeyUsage=serverAuth'; fi
    if [[ "$name" == client ]]; then usage='extendedKeyUsage=clientAuth'; fi
    openssl x509 -req -in "$name.csr" "${signer[@]}" -days 1 -out "$name.pem" \
      -extfile <(printf '%b\n' "$usage")
  done
  openssl verify -CAfile ca.pem -verify_hostname visibility.test trusted.pem
  openssl verify -CAfile ca.pem -purpose sslclient client.pem
)
# Independent single-node cluster for the second TLS route.
second_node=$(docker run -d -p 127.0.0.1:19202:9200 \
  -e discovery.type=single-node -e cluster.name=visibility-second -e xpack.security.enabled=false \
  -e ingest.geoip.downloader.enabled=false -e 'ES_JAVA_OPTS=-Xms512m -Xmx512m' \
  -e cluster.routing.allocation.disk.watermark.low=512mb \
  -e cluster.routing.allocation.disk.watermark.high=256mb \
  -e cluster.routing.allocation.disk.watermark.flood_stage=128mb "$image")
second=http://127.0.0.1:19202
for attempt in {1..90}; do
  if curl -fs --max-time 3 "$second/_cluster/health?wait_for_status=yellow&timeout=1s" | jq -e '.timed_out == false' >/dev/null; then break; fi
  sleep 2
done
curl -fsS "$second/" | tee results/second-node.json | jq -e '.cluster_uuid != "_na_"'
test "$(jq -r .cluster_uuid results/second-node.json)" != "$(jq -r .cluster_uuid results/node-version.json)"
curl -fsS -X PUT "$second/_template/temporal_eval" -H 'Content-Type: application/json' \
  --data-binary @go/schema/elasticsearch/visibility/index_template_v7.json | jq -e '.acknowledged'
python3 -u evals/visibility/single_history.py | tee results/single-history.log
# A numeric subfield rejects the unmodified workflow ID wf but accepts 123.
index=temporal_visibility_v1_eval_history_rust
mapping='{"properties":{"WorkflowId":{"type":"keyword","fields":{"numeric":{"type":"long","ignore_malformed":false}}}}}'
curl -fsS -X PUT "$base/$index/_mapping" -H 'Content-Type: application/json' --data-binary "$mapping" | jq -e '.acknowledged'
curl -fsS -X PUT "$base/temporal_visibility_v1_eval_mapping_go" -H 'Content-Type: application/json' --data-binary "{\"mappings\":$mapping}" | jq -e '.acknowledged'
(cd rust && MAPPING_REJECT=1 RUST_MIN_STACK=16777216 cargo test --locked -p temporal-server --test startup \
  elasticsearch_service::recover -- --exact --nocapture 2>&1 | tee ../results/mapping-reject.log)
grep -F 'mapping peer acked=' results/mapping-reject.log
grep -E 'status: 400.*mapper_parsing_exception' results/mapping-reject.log
grep -F '"error":"visibility task received NACK","error-type":"serviceerror.Unavailable"' results/mapping-reject.log
bad_id=$(tail -1 results/pending.ids)
peer_id=$(head -1 results/pending.ids)
test "$(pg_history -Atc 'SELECT task_id FROM visibility_tasks WHERE shard_id=1')" = "$bad_id"
test "$(pg_history -Atc "SELECT count(*) FROM queue_messages WHERE left(queue_name,2)='4_'")" -eq 0
peer_run=$(pg_primary -Atc "SELECT trim(run_id) FROM executions_visibility WHERE workflow_id='123'")
curl -fsS "$base/$index/_doc/123~$peer_run" | tee results/mapping-peer.json | jq -e --argjson id "$peer_id" '._version==$id'
mapping_range=$(pg_history -Atc 'SELECT range_id FROM shards WHERE shard_id=1')
test "$mapping_range" -gt "$outage_range"
# Fork the pending checkpoint to compare exhaustion and repair independently.
pg_dlq() {
  PGPASSWORD=disposable psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -U postgres -d mapping_dlq "$@"
}
PGPASSWORD=disposable psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -U postgres -d postgres -c 'CREATE DATABASE mapping_dlq TEMPLATE history_eval'
pg_dlq -c "UPDATE schema_version SET db_name='mapping_dlq'"
for phase in recover settled; do
  (cd rust && MAPPING_DLQ=1 RUST_MIN_STACK=16777216 cargo test --locked -p temporal-server --test startup \
    "elasticsearch_service::$phase" -- --exact --nocapture 2>&1 | tee "../results/mapping-dlq-$phase.log")
  test "$(pg_dlq -Atc "SELECT count(*) FROM queue_messages WHERE left(queue_name,2)='4_'")" -eq 1
  test "$(pg_dlq -Atc 'SELECT count(*) FROM visibility_tasks')" -eq 0
done
grep -F 'mapping DLQ checkpoint after two attempts' results/mapping-dlq-recover.log
grep -F 'deliveries=0' results/mapping-dlq-settled.log
curl -fsS -X PUT "$base/$index/_mapping" -H 'Content-Type: application/json' --data-binary "${mapping/false/true}" | jq -e '.acknowledged'
HISTORY_FRONTEND=1 compare_frontends history-frontend
recovered_range=$(pg_history -Atc 'SELECT range_id FROM shards WHERE shard_id=1')
test "$recovered_range" -gt "$mapping_range"
test "$(pg_primary -Atc 'SELECT count(*) FROM executions_visibility')" -eq 2
pg_primary -Atc "SELECT _version FROM executions_visibility WHERE workflow_id='wf' AND status=2 AND search_attributes->>'Keyword01'='blue' AND close_time IS NOT NULL" | grep -Fx "$(cat results/close.task)"
test "$(pg_history -Atc 'SELECT count(*) FROM visibility_tasks WHERE shard_id=1')" -eq 0
grep -Fx "$(cat results/start.task)" results/pending.ids
grep -F "tasks=[$bad_id]" results/history-rust.log
curl -fsS "$base/$index/_doc/123~$peer_run" | jq -e --slurpfile peer results/mapping-peer.json '. == $peer[0]'
echo "PostgreSQL shard reacquired range $seed_range -> $both_range -> $outage_range -> $mapping_range -> $recovered_range, pending visibility tasks 2 -> 0" | tee results/recovery.log
# A new process must restore the committed checkpoint and advance without redelivery.
(cd rust && RUST_MIN_STACK=16777216 cargo test --locked -p temporal-server --test startup \
  elasticsearch_service::settled -- --exact --nocapture | tee ../results/history-settled.log)
last_high=$(sed -n 's/^durable visibility checkpoint .* high=\([0-9]*\) .*/\1/p' results/history-rust.log | tail -1)
test -n "$last_high"
grep -E "^settled visibility restored=$last_high advanced=[0-9]+ deliveries=0$" results/history-settled.log
settled_range=$(pg_history -Atc 'SELECT range_id FROM shards WHERE shard_id=1')
test "$settled_range" -gt "$recovered_range"
test "$(pg_history -Atc 'SELECT count(*) FROM visibility_tasks WHERE shard_id=1')" -eq 0
doc_id=$(jq -r '._id' results/close.json)
curl -fsS "$base/temporal_visibility_v1_eval_history_rust/_doc/$doc_id" | jq -e --slurpfile close results/close.json '. == $close[0]'
echo "PostgreSQL second restart range $settled_range restored high $last_high, no pending tasks or deliveries" | tee -a results/recovery.log
grep -F "History to both Frontends close" results/history-frontend-go.log
test -s results/close.pb
cp evals/visibility/history.go.inc "go/$pkg/history_eval_test.go"
(cd go && go test -timeout 120s -tags disable_grpc_modules,test_dep -vet=off -count=1 -v \
  -run '^TestESVisibilitySuite$/^TestHistoryNode$' "./$pkg" | tee ../results/history-go.log)
grep -F 'History close matched version' results/history-go.log
(cd go && go test -timeout 120s -tags disable_grpc_modules,test_dep -vet=off -count=1 -v -run '^TestExecutableSuite$/^TestVisibilityMappingRestart$' ./service/history/queues | tee ../results/mapping-queue-go.log)
grep -F 'PASS: TestExecutableSuite/TestVisibilityMappingRestart' results/mapping-queue-go.log

export RUST_LIST_EVAL="$PWD/rust/target/debug/examples/elasticsearch_list"
curl -fsS -X PUT "$base/temporal_visibility_v1_eval_list" -H 'Content-Type: application/json' \
  --data-binary '{"mappings":{"properties":{"CustomKeywordField":{"type":"keyword"},"CustomIntField":{"type":"long"},"CustomTextField":{"type":"text"}}}}' | jq -e '.acknowledged'
cp evals/visibility/list.go.inc "go/$pkg/list_eval_test.go"
(cd go && go test -timeout 120s -tags disable_grpc_modules,test_dep -vet=off -count=1 -v \
  -run '^TestESVisibilitySuite$/^TestListNode$' "./$pkg" | tee ../results/list-go.log)
grep -F 'PASS: TestESVisibilitySuite/TestListNode' results/list-go.log

cp evals/visibility/manager.go.inc go/common/persistence/visibility/es_manager_eval_test.go
(cd go && go test -timeout 120s -tags disable_grpc_modules,test_dep -vet=off -count=1 -v \
  -run '^TestElasticsearchManagerParity$' ./common/persistence/visibility | tee ../results/manager-go.log)
grep -F 'PASS: TestElasticsearchManagerParity' results/manager-go.log

compare_frontends frontend
