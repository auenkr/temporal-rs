#!/usr/bin/env bash
# Disposable Actions runner only. Each node retains its own data across restart.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true ]]
wait_ring() {
  local status
  for _ in {1..60}; do
    status=$(docker exec m1-db1 nodetool status 2>/dev/null || true)
    if [[ $(grep -c '^UN ' <<<"$status") == "$1" && $(grep -c '^DN ' <<<"$status") == "$2" ]]; then
      echo "$status"
      return
    fi
    sleep 3
  done
  echo "$status"
  exit 1
}
case "$1" in
  healthy)
    docker network create --subnet 172.29.48.0/24 m1-ring
    for n in 1 2 3; do
      publish=()
      if [[ ${HISTORY_RF3:-} == true && $n == 1 ]]; then publish=(-p 127.0.0.1:9042:9042); fi
      docker run -d "${publish[@]}" --name "m1-db$n" --network m1-ring --ip "172.29.48.1$n" \
        -e CASSANDRA_SEEDS="$SEED" -e MAX_HEAP_SIZE=768M -e HEAP_NEWSIZE=128M \
        -e CASSANDRA_NUM_TOKENS=16 -e JVM_EXTRA_OPTS=-Dcassandra.ring_delay_ms=3000 cassandra:4.1
      wait_ring "$n" 0
      for _ in {1..30}; do
        if docker exec "m1-db$n" cqlsh -e 'describe cluster'; then break; fi
        sleep 2
      done
      docker exec "m1-db$n" cqlsh -e 'describe cluster'
    done
    if [[ ${RPC_QUORUM:-} == true ]]; then
      if [[ ${EVALS_SCENARIO:-} != rename_rpc ]]; then exit 0; fi
      # Three JVMs share a runner. Allow the first Paxos writes to finish during startup.
      for n in 1 2 3; do
        docker exec "m1-db$n" nodetool settimeout cascontention 8000
        docker exec "m1-db$n" nodetool settimeout write 8000
      done
      exit 0
    fi
    docker exec m1-db1 cqlsh -e "CREATE KEYSPACE matching_test WITH replication = {'class':'SimpleStrategy','replication_factor':3};"
    sed -n '/^CREATE TABLE cluster_metadata_info /,/};/p; /^CREATE TABLE cluster_membership$/,/};/p; /^CREATE INDEX cm_/p' go/schema/cassandra/temporal/schema.cql | docker exec -i m1-db1 cqlsh -k matching_test
    ;;
  outage) docker kill m1-db2 m1-db3; wait_ring 1 2 ;;
  freeze) docker pause m1-db1 m1-db2 m1-db3 ;;
  quorum-loss)
    docker kill m1-db2 m1-db3
    docker unpause m1-db1
    wait_ring 1 2
    ;;
  restore)
    docker start m1-db2 m1-db3
    wait_ring 3 0
    for n in 2 3; do docker exec "m1-db$n" nodetool status; done
    ;;
  loss) docker kill m1-db3; wait_ring 2 1 ;;
  recovery) docker start m1-db3; wait_ring 3 0; docker exec m1-db3 nodetool status ;;
  *) exit 2 ;;
esac
