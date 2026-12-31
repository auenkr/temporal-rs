#!/usr/bin/env bash
# Opt-in MySQL jobs each have their own service container.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
if [[ ${CHILD_MYSQL:-0} != 1 && ${REVERSE_MYSQL:-0} != 1 && ${MIGRATION_MYSQL:-false} != true ]]; then
  exec "$here/setup-postgres.sh" "$@"
fi
[[ $GITHUB_ACTIONS == true && $SQL_HOST == 127.0.0.1 && $SQL_PORT == 33306 ]]
if [[ ${MIGRATION_MYSQL:-false} == true ]]; then
  [[ ${MIGRATION_FRONTEND:-false} == true && $SQL_USER == root && ${CHILD_MYSQL:-0} != 1 && ${REVERSE_MYSQL:-0} != 1 ]]
  [[ $1 == temporal_business_ids && $2 == temporal_visibility_business_ids ]]
elif [[ ${REVERSE_MYSQL:-0} == 1 ]]; then
  [[ $EVALS_SCENARIO == history_reverse && ( $1 == temporal_baseline || $1 == temporal_rust_history ) ]]
else
  [[ $EVALS_SCENARIO == build_child || $EVALS_SCENARIO == build_fair ]]
  [[ $1 == temporal_baseline || $1 == temporal_negative || $1 == temporal_rust_matching ]]
fi
[[ $2 == "temporal_visibility_${1#temporal_}" ]]
export SQL_PLUGIN=mysql8
for db in "$1" "$2"; do
  kind=temporal
  if [[ $db == "$2" ]]; then kind=visibility; fi
  "$SQL_TOOL" --db "$db" create
  "$SQL_TOOL" --db "$db" setup-schema -v 0.0
  "$SQL_TOOL" --db "$db" update-schema -d "$here/../../go/schema/mysql/v8/$kind/versioned"
done
