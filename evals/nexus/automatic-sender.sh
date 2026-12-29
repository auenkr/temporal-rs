# Sourced by the disposable Actions History jobs. Never share target storage.
set -euo pipefail
[[ $GITHUB_ACTIONS == true && $SQL_HOST == 127.0.0.1 && $SQL_PORT == 5432 &&
   $NEXUS_AUTOMATIC == true && $NEXUS_CONTINUOUS_TLS == true &&
   $EVALS_SCENARIO == nexus_tls_successor && $RUNNER_TEMP == /* ]]
case "$DBNAME" in
  temporal_baseline|temporal_rust_history) ;;
  *) exit 1 ;;
esac
# The target alone can approach the default connection limit during takeover.
# Keep the independent sender off its PostgreSQL instance.
sender_db=$(docker run --detach --rm --publish 127.0.0.1:15432:5432 \
  --env POSTGRES_USER="$SQL_USER" --env POSTGRES_PASSWORD="$SQL_PASSWORD" postgres:17.5)
cleanup_nexus_sender() {
  if [[ -n ${sender_pid:-} ]]; then
    kill "$sender_pid" 2>/dev/null || true
    wait "$sender_pid" || true
  fi
  if [[ -n ${companion_pid:-} ]]; then
    kill "$companion_pid" 2>/dev/null || true
    wait "$companion_pid" || true
  fi
  if [[ -f $RUNNER_TEMP/nexus-history-tls/responses ]]; then
    cat "$RUNNER_TEMP/nexus-history-tls/responses"
  fi
  docker rm -f "$sender_db" >/dev/null
}
trap cleanup_nexus_sender EXIT
timeout 60 bash -c 'until pg_isready -h 127.0.0.1 -p 15432 -U temporal; do sleep 1; done'
SQL_PORT=15432 bash scripts/setup-postgres.sh "${DBNAME}_sender" "${VISIBILITY_DBNAME}_sender"
dir="$RUNNER_TEMP/nexus-history-tls"
cat > "$dir/sender.yaml" <<'YAML'
callback.allowedAddresses:
  - value:
      - Pattern: "127.0.0.1:7243"
        AllowInsecure: false
callback.retryPolicy.initialInterval:
  - value: 15s
callback.retryPolicy.maxInterval:
  - value: 15s
YAML
if [[ ${NEXUS_SENDER_SWAP:-false} == true ]]; then
  sed -i 's/value: 15s/value: 28s/g' "$dir/sender.yaml"
fi
if [[ ${NEXUS_LOST_ACK:-false} == true ]]; then
  # Only this fixture sends through the response gate.
  sed -i 's/127.0.0.1:7243/127.0.0.1:17443/' "$dir/sender.yaml"
fi
: > "$dir/responses"
sender_env=(env -i PATH="$PATH" HOME="$HOME" DB=postgres12 POSTGRES_SEEDS=127.0.0.1 DB_PORT=15432
  POSTGRES_USER="$SQL_USER" POSTGRES_PWD="$SQL_PASSWORD" NUM_HISTORY_SHARDS=4
  DBNAME="${DBNAME}_sender" VISIBILITY_DBNAME="${VISIBILITY_DBNAME}_sender"
  BIND_ON_IP=127.0.0.2 TEMPORAL_BROADCAST_ADDRESS=127.0.0.2
  DYNAMIC_CONFIG_FILE_PATH="$dir/sender.yaml" SSL_CERT_FILE="$dir/roots.pem")
roles=()
if [[ ${NEXUS_RUST_SENDER:-false} == true ]]; then
  "${sender_env[@]}" "$GO_SERVER" --allow-no-auth start --service matching --service frontend --service worker > "$dir/companion.log" 2>&1 &
  companion_pid=$!
  timeout 60 bash -c 'until (echo >/dev/tcp/127.0.0.2/7235) 2>/dev/null; do sleep 1; done'
  if [[ ${NEXUS_SENDER_SWAP:-false} == true ]]; then
    test "/proc/$companion_pid/exe" -ef "$GO_SERVER"
    # The eval owns, stops and reaps each independent History process.
    return 0
  fi
  roles=(--service history)
fi
"${sender_env[@]}" RESPONSE_FILE="$dir/responses" "$dir/sender" --allow-no-auth start "${roles[@]}" > "$dir/sender.log" 2>&1 &
sender_pid=$!
if [[ ${NEXUS_RUST_SENDER:-false} == true ]]; then
  timeout 60 bash -c 'until (echo >/dev/tcp/127.0.0.2/7234) 2>/dev/null; do sleep 1; done'
  test "/proc/$sender_pid/exe" -ef "$dir/sender"
  test "/proc/$companion_pid/exe" -ef "$GO_SERVER"
  ss -lntp | grep -F '127.0.0.2:7234 ' | grep -F "pid=$sender_pid,"
  echo "Native sender History=rust pid=$sender_pid companion=go pid=$companion_pid"
fi
