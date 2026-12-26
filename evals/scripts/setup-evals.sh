#!/usr/bin/env bash
# Only the opt-in Matching child matrix uses MySQL. Each job has its own service container.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
if [[ ${CHILD_MYSQL:-0} != 1 ]]; then
  exec "$here/setup-postgres.sh" "$@"
fi
[[ $GITHUB_ACTIONS == true && $SQL_HOST == 127.0.0.1 && $SQL_PORT == 33306 ]]
[[ $EVALS_SCENARIO == build_child || $EVALS_SCENARIO == build_fair ]]
[[ $1 == temporal_baseline || $1 == temporal_negative || $1 == temporal_rust_matching ]]
[[ $2 == "temporal_visibility_${1#temporal_}" ]]
export SQL_PLUGIN=mysql8
for db in "$1" "$2"; do
  kind=temporal
  if [[ $db == "$2" ]]; then kind=visibility; fi
  "$SQL_TOOL" --db "$db" create
  "$SQL_TOOL" --db "$db" setup-schema -v 0.0
  "$SQL_TOOL" --db "$db" update-schema -d "$here/../../go/schema/mysql/v8/$kind/versioned"
done
