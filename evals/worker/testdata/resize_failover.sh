#!/usr/bin/env bash
# Only the isolated Actions test owns this private cluster. Temporal's DB stays up.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && -n ${RESIZE_PG_ROOT:-} ]]
cd "$RESIZE_PG_ROOT"
export PATH="$(find /usr/lib/postgresql -name pg_ctl -type f | sort -V | tail -1 | xargs dirname):$PATH"
export PGPORT=5432 PGUSER=postgres PGDATABASE=postgres PGCONNECT_TIMEOUT=3
query() { psql -XAtq -v ON_ERROR_STOP=1 -h "$PWD/s$1" -c "$2"; }
start_node() {
  mkdir -m700 "s$1"
  echo "synchronous_standby_names = ''" >> "d$1/postgresql.conf"
  pg_ctl -D "d$1" -l "$PWD/postgres-$1.log" -o "-k $PWD/s$1 -c listen_addresses='' -c synchronous_commit=remote_apply -c fsync=on" -w start
}
check_sync() {
  [[ $(query "$1" "SELECT count(*) FROM pg_stat_replication WHERE application_name='resize_peer' AND state='streaming' AND sync_state='sync'") == 1 ]]
}
pair() {
  local next=$(( $1 + 1 ))
  pg_basebackup -d "host=$PWD/s$1 user=postgres application_name=resize_peer" -D "d$next" -R -X stream -c fast
  echo "primary_conninfo = 'host=$PWD/s$1 port=5432 user=postgres application_name=resize_peer'" >> "d$next/postgresql.auto.conf"
  start_node "$next"
  echo "synchronous_standby_names = 'resize_peer'" >> "d$1/postgresql.conf"
  pg_ctl -D "d$1" reload
  for i in {1..100}; do if check_sync "$1"; then break; fi; sleep .1; done
  check_sync "$1"
  [[ $(query "$1" 'SHOW synchronous_commit') == remote_apply && $(query "$1" 'SHOW fsync') == on ]]
  [[ $(query "$next" 'SELECT pg_is_in_recovery()') == t ]]
  echo "primary=$1 standby=$next streaming sync remote_apply fsync=on"
  echo "$1" > current
}
promote_checked() {
  local old=$1 next=$(( $1 + 1 )) before=$2 state=$3
  local rc=0
  pg_ctl -D "d$old" status || rc=$?
  [[ $rc == 3 && ! -e d$old/postmaster.pid && ! -S s$old/.s.PGSQL.5432 ]]
  [[ $(query "$next" 'SELECT pg_is_in_recovery()') == t ]]
  pg_ctl -D "d$next" -w promote
  [[ $(query "$next" 'SELECT pg_is_in_recovery()') == f && $(query "$next" "$state") == "$before" ]]
  echo "promoted=$next state=$before"
  pair "$next"
}
claims='SELECT target,owner,operation FROM eval_ecs_claims ORDER BY target'
case "$1" in
  init)
    pg_ctl --version
    initdb -U postgres -A trust -D d0 --no-locale -E UTF8 >/dev/null
    start_node 0
    pair 0 ;;
  promote|stop-claims)
    old=$(cat current); next=$((old+1))
    check_sync "$old"
    state='SELECT issued,applied,capacity,(SELECT count(*) FROM eval_resize_ops WHERE target=$$demo/fixture$$) FROM eval_resize_targets WHERE target=$$demo/fixture$$'
    if [[ $1 == stop-claims ]]; then state=$claims; fi
    before=$(query "$old" "$state")
    [[ -n $before && $(query "$next" "$state") == "$before" ]]
    pg_ctl -D "d$old" -m fast -w stop
    rc=0; pg_ctl -D "d$old" status || rc=$?
    [[ $rc == 3 && ! -e d$old/postmaster.pid && ! -S s$old/.s.PGSQL.5432 ]]
    echo "old=$old stopped status=$rc before promotion state=$before"
    if [[ $1 == stop-claims ]]; then
      printf '%s\n' "$before" > stopped-claims
    else
      promote_checked "$old" "$before" "$state"
    fi ;;
  promote-claims)
    promote_checked "$(cat current)" "$(cat stopped-claims)" "$claims"
    rm stopped-claims ;;
  stop-cutover)
    check_sync 0
    pg_ctl -D d0 -m fast -w stop
    [[ ! -S s0/.s.PGSQL.5432 ]] ;;
  restart-cutover)
    pg_ctl -D d0 -l "$PWD/postgres-0.log" -o "-k $PWD/s0 -c listen_addresses='' -c synchronous_commit=remote_apply -c fsync=on" -w start
    for i in {1..150}; do if check_sync 0; then break; fi; sleep .1; done
    check_sync 0 ;;
  cleanup)
    for dir in d[0-9]*; do
      if [[ -f $dir/postmaster.pid ]]; then pg_ctl -D "$dir" -m fast -w stop; fi
    done ;;
  *) exit 2 ;;
esac
