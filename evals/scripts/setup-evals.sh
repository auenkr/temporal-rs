#!/usr/bin/env bash
# Matching child and migration probes opt into MySQL. Each job has its own service container.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
if [[ ${MIGRATION_MYSQL:-false} == true ]]; then
  [[ ${MIGRATION_FRONTEND:-false} == true && $SQL_USER == root && ${CHILD_MYSQL:-0} != 1 ]]
  [[ $1 == temporal_business_ids && $2 == temporal_visibility_business_ids ]]
elif [[ ${CHILD_MYSQL:-0} != 1 ]]; then
  exec "$here/setup-postgres.sh" "$@"
else
  [[ $EVALS_SCENARIO == build_child || $EVALS_SCENARIO == build_fair ]]
  [[ $1 == temporal_baseline || $1 == temporal_negative || $1 == temporal_rust_matching ]]
  [[ $2 == "temporal_visibility_${1#temporal_}" ]]
fi
[[ $GITHUB_ACTIONS == true && $SQL_HOST == 127.0.0.1 && $SQL_PORT == 33306 ]]
export SQL_PLUGIN=mysql8
for db in "$1" "$2"; do
  kind=temporal
  if [[ $db == "$2" ]]; then kind=visibility; fi
  "$SQL_TOOL" --db "$db" create
  "$SQL_TOOL" --db "$db" setup-schema -v 0.0
  "$SQL_TOOL" --db "$db" update-schema -d "$here/../../go/schema/mysql/v8/$kind/versioned"
done
