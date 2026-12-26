#!/usr/bin/env bash
set -euo pipefail
case "$1" in
  go|rust) export MATCHING_IMPL="$1" ;;
  *) exit 2 ;;
esac
export FRONTEND_IMPL=go HISTORY_IMPL=go WORKER_IMPL=go
label="${EVALS_SCENARIO}_$MATCHING_IMPL"
export DBNAME="temporal_$label" VISIBILITY_DBNAME="visibility_$label"
export MATCHING_CASSANDRA_CONFIG="$RUNNER_TEMP/$label.yaml"
mkdir -p "$RESULTS"
rf=1
export CQL_HOST=127.0.0.1
if [[ ${RPC_QUORUM:-} == true ]]; then
  rf=3
  export CQL_HOST="$SEED"
fi
docker exec "$CASSANDRA" cqlsh -e "CREATE KEYSPACE $DBNAME WITH replication = {'class':'SimpleStrategy','replication_factor':$rf};"
docker exec -i "$CASSANDRA" cqlsh -k "$DBNAME" < ../go/schema/cassandra/temporal/schema.cql
docker exec "$CASSANDRA" cqlsh -k "$DBNAME" -e "CREATE TABLE schema_version (keyspace_name text PRIMARY KEY, curr_version text); INSERT INTO schema_version (keyspace_name,curr_version) VALUES ('$DBNAME','1.13');"
"$SQL_TOOL" --db "$VISIBILITY_DBNAME" create
"$SQL_TOOL" --db "$VISIBILITY_DBNAME" setup-schema -v 0.0
"$SQL_TOOL" --db "$VISIBILITY_DBNAME" update-schema -d ../go/schema/postgresql/v12/visibility/versioned
awk '
  /else if eq \$db "postgres12"/ { postgres=1 }
  postgres && /^        default:/ {
    print "        default:"
    print "            cassandra:"
    if (ENVIRON["RPC_QUORUM"] != "true") {
      print "                maxConns: 3"
      print "                datacenter: datacenter1"
      print "                consistency:"
      print "                    default:"
      print "                        consistency: LOCAL_ONE"
      print "                        serialConsistency: SERIAL"
    }
    print "                hosts: " ENVIRON["CQL_HOST"]
    print "                writeTimeout: 3s"
    print "                keyspace: " ENVIRON["DBNAME"]
    skip=1
  }
  postgres && /^        visibility:/ { postgres=0; skip=0 }
  !skip {print}
' ../go/common/config/config_template_embedded.yaml > "$MATCHING_CASSANDRA_CONFIG"
if [[ "${2:-}" == setup-only ]]; then return 0; fi
if [[ ${RPC_QUORUM:-} == true ]]; then
  for n in 1 2 3; do
    for attempt in {1..5}; do
      if docker exec "m1-db$n" cqlsh -k "$DBNAME" -e "CONSISTENCY ALL; INSERT INTO schema_version (keyspace_name,curr_version) VALUES ('$DBNAME','1.13') IF NOT EXISTS;" | grep -F '1.13'; then
        break
      fi
      if [[ $attempt == 5 ]]; then exit 1; fi
      sleep 2
    done
  done
fi
report="$RESULTS/$label.json"
../bin/evals run -label "$label" -iterations 1 -out "$report" -logs "$RESULTS/$label-logs"
count=4
if [[ "$EVALS_SCENARIO" == build_handoff || "$EVALS_SCENARIO" == rename_rpc ]]; then count=1; fi
if [[ ${RPC_QUORUM:-} == true ]]; then count=2; fi
jq -e --arg impl "$MATCHING_IMPL" --argjson count "$count" '.services.matching.impl == $impl and .services.matching.pid > 0 and (.scenarios | length == $count)' "$report"
docker exec "$CASSANDRA" cqlsh -k "$DBNAME" -e 'SELECT COUNT(*) FROM tasks WHERE type=1 ALLOW FILTERING;' | tee "$RESULTS/$label-leases.txt"
grep -Eq '^[[:space:]]*[1-9][0-9]*[[:space:]]*$' "$RESULTS/$label-leases.txt"
if [[ "$MATCHING_IMPL" == rust ]]; then
  ../bin/evals compare "$RESULTS/${EVALS_SCENARIO}_go.json" "$report" | tee -a "$GITHUB_STEP_SUMMARY"
fi
