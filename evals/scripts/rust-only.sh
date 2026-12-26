#!/usr/bin/env bash
# Run from the repo root on the Actions Linux runner. No checkout or host tools
# are mounted inside the service or SDK containers.
set -euo pipefail
mkdir -p results
root=$(mktemp -d)
cp rust/target/release/temporal-server "$root/server"
cp rust/target/release/examples/official_sdk "$root/sdk"
cp evals/config/matrix.yaml "$root/dynamic.yaml"
ldd "$root/server" "$root/sdk" | awk '$2 == "=>" && $3 ~ /^\// {print $3} $1 ~ /^\// && NF > 1 {print $1}' | sort -u | while read -r lib; do
  cp -L --parents "$lib" "$root"
done
printf 'FROM scratch\nCOPY . /\n' | docker build -t rust-smoke -f - "$root"
sha256sum "$root/server" "$root/sdk" | tee results/binaries.txt
services=(matching history frontend worker)
declare -A ports=([matching]=7235 [history]=7234 [frontend]=7233 [worker]=7239) previous=()
namespace=evals-rust-only
runtime=(--network host --read-only --user 65534:65534 --cap-drop ALL --security-opt no-new-privileges)
stop() {
  for service in worker frontend history matching; do
    docker stop -t 45 "smoke-$service" >/dev/null || continue
    docker logs "smoke-$service" >"results/$phase-$service.log" 2>&1
    docker rm "smoke-$service" >/dev/null
  done
}
trap stop EXIT
start() {
  local service=$1 port=${ports[$1]} extra=()
  if [[ $service == worker ]]; then extra=(-e TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="$namespace"); fi
  docker run -d --name "smoke-$service" "${runtime[@]}" "${extra[@]}" \
    -e DB=postgres12 -e POSTGRES_SEEDS=127.0.0.1 -e DB_PORT=5432 -e POSTGRES_USER=temporal \
    -e POSTGRES_PWD=temporal -e DBNAME=temporal -e VISIBILITY_DBNAME=temporal_visibility \
    -e NUM_HISTORY_SHARDS=4 -e BIND_ON_IP=127.0.0.1 -e TEMPORAL_BROADCAST_ADDRESS=127.0.0.1 \
    -e DYNAMIC_CONFIG_FILE_PATH=/dynamic.yaml rust-smoke /server --allow-no-auth start --service "$service"
  for ((i=0; i<180; i++)); do
    [[ $(docker inspect -f '{{.State.Running}}' "smoke-$service") == true ]] || { docker logs "smoke-$service"; exit 1; }
    if (echo >/dev/tcp/127.0.0.1/"$port") 2>/dev/null; then return; fi
    sleep .5
  done
  echo "No listener for $service" >&2
  exit 1
}
verify() {
  local service pid
  for service in "${services[@]}"; do
    pid=$(docker inspect -f '{{.State.Pid}}' "smoke-$service")
    [[ $pid -gt 0 && $pid != "${previous[$service]:-}" ]]
    sudo cmp "$root/server" "/proc/$pid/exe"
    docker top "smoke-$service" -eo pid,args | tee -a results/pids.txt | grep -F -- "/server --allow-no-auth start --service $service"
    sudo ss -lntp "sport = :${ports[$service]}" | grep -F "pid=$pid,"
  done
}
sdk() {
  timeout 150 docker run --rm "${runtime[@]}" -e SAVED_RUN_ID="${run:-}" rust-smoke \
    /sdk http://127.0.0.1:7233 "$namespace" rust-only-order "$1"
}
for phase in pause resume; do
  start matching
  start history
  start frontend
  if [[ $phase == pause ]]; then sdk register; fi
  start worker
  verify
  sdk "$phase" | tee "results/$phase.txt"
  verify
  if [[ $phase == pause ]]; then
    run=$(sed -n 's/^paused run=\([^ ]*\) query=3$/\1/p' results/pause.txt)
    [[ -n $run ]]
    for service in "${services[@]}"; do previous[$service]=$(docker inspect -f '{{.State.Pid}}' "smoke-$service"); done
    stop
  else
    grep -F 'query=3, result=7, replay passed' results/resume.txt
  fi
done
