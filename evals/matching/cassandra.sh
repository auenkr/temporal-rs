#!/usr/bin/env bash
set -euo pipefail
case "$1" in
  go|rust) export MATCHING_IMPL="$1" ;;
  *) exit 2 ;;
esac
export FRONTEND_IMPL=go HISTORY_IMPL=go WORKER_IMPL=go
export DBNAME="temporal_$MATCHING_IMPL" VISIBILITY_DBNAME="visibility_$MATCHING_IMPL"
export MATCHING_CASSANDRA_CONFIG="$RUNNER_TEMP/matching-$MATCHING_IMPL.yaml"
mkdir -p "$RESULTS"
docker exec "$CASSANDRA" cqlsh -e "CREATE KEYSPACE $DBNAME WITH replication = {'class':'SimpleStrategy','replication_factor':1};"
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
    print "                hosts: 127.0.0.1"
    print "                keyspace: " ENVIRON["DBNAME"]
    skip=1
  }
  postgres && /^        visibility:/ { postgres=0; skip=0 }
  !skip {print}
' ../go/common/config/config_template_embedded.yaml > "$MATCHING_CASSANDRA_CONFIG"
report="$RESULTS/$MATCHING_IMPL.json"
../bin/evals run -label "$MATCHING_IMPL" -iterations 1 -out "$report" -logs "$RESULTS/$MATCHING_IMPL-logs"
jq -e --arg impl "$MATCHING_IMPL" '.services.matching.impl == $impl and .services.matching.pid > 0 and (.scenarios | length == 4)' "$report"
docker exec "$CASSANDRA" cqlsh -k "$DBNAME" -e 'SELECT COUNT(*) FROM tasks WHERE type=1 ALLOW FILTERING;' | tee "$RESULTS/$MATCHING_IMPL-leases.txt"
grep -Eq '^[[:space:]]*[1-9][0-9]*[[:space:]]*$' "$RESULTS/$MATCHING_IMPL-leases.txt"
if [[ "$MATCHING_IMPL" == rust ]]; then
  ../bin/evals compare "$RESULTS/go.json" "$report" | tee -a "$GITHUB_STEP_SUMMARY"
fi
