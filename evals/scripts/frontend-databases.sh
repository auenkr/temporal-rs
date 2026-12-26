# Sourced by the paired Frontend workflow before any schema creation.
frontend_databases() {
  local scenario=$1 side=$2
  [[ ${GITHUB_ACTIONS:-} == true && ${SQL_HOST:-} == 127.0.0.1 && ${SQL_PORT:-} == 5432 ]] || return 1
  [[ $side == go || $side == rust ]] || return 1
  [[ $scenario =~ ^[a-z_]+$ ]] || return 1
  if [[ $scenario == operator_lifecycle ]]; then
    export DBNAME="operator_$side" VISIBILITY_DBNAME="operator_${side}_visibility"
  else
    export DBNAME="temporal_${scenario}_$side" VISIBILITY_DBNAME="visibility_${scenario}_$side"
  fi
}
