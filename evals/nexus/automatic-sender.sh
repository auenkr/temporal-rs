# Sourced by the disposable Actions History jobs. Never share target storage.
set -euo pipefail
[[ $GITHUB_ACTIONS == true && $SQL_HOST == 127.0.0.1 && $SQL_PORT == 5432 &&
   $NEXUS_AUTOMATIC == true && $NEXUS_CONTINUOUS_TLS == true &&
   $EVALS_SCENARIO == nexus_tls_successor && $RUNNER_TEMP == /* ]]
case "$DBNAME" in
  temporal_baseline|temporal_rust_history) ;;
  *) exit 1 ;;
esac
bash scripts/setup-postgres.sh "${DBNAME}_sender" "${VISIBILITY_DBNAME}_sender"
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
: > "$dir/responses"
env -i PATH="$PATH" HOME="$HOME" DB=postgres12 POSTGRES_SEEDS=127.0.0.1 DB_PORT=5432 \
  POSTGRES_USER="$SQL_USER" POSTGRES_PWD="$SQL_PASSWORD" NUM_HISTORY_SHARDS=4 \
  DBNAME="${DBNAME}_sender" VISIBILITY_DBNAME="${VISIBILITY_DBNAME}_sender" \
  BIND_ON_IP=127.0.0.2 TEMPORAL_BROADCAST_ADDRESS=127.0.0.2 \
  DYNAMIC_CONFIG_FILE_PATH="$dir/sender.yaml" SSL_CERT_FILE="$dir/roots.pem" \
  RESPONSE_FILE="$dir/responses" "$dir/sender" --allow-no-auth start > "$dir/sender.log" 2>&1 &
sender_pid=$!
trap 'kill "$sender_pid" 2>/dev/null || true; wait "$sender_pid" || true' EXIT
