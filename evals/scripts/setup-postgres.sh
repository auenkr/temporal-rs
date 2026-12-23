#!/usr/bin/env bash
# Creates the default and visibility databases with Go's own schema tool.
# Usage: SQL_TOOL=path/to/temporal-sql-tool setup-postgres.sh <database> <visibility database>
# Connection settings come from SQL_HOST, SQL_PORT, SQL_USER and SQL_PASSWORD, which the tool reads.
set -euo pipefail
schema="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)/go/schema/postgresql/v12"
export SQL_PLUGIN=postgres12

install_schema() {
  local db=$1 dir=$2
  "$SQL_TOOL" --db "$db" create
  "$SQL_TOOL" --db "$db" setup-schema -v 0.0
  "$SQL_TOOL" --db "$db" update-schema -d "$dir"
}

install_schema "$1" "$schema/temporal/versioned"
install_schema "$2" "$schema/visibility/versioned"
