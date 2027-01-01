# Sourced by scripts that need the disposable Elasticsearch nodes of a GitHub-hosted job.
# They use `base` for the address of the first node.
cleanup_node() {
  local exit_status=$?
  if [[ -n "${frontend_pid:-}" ]]; then touch results/frontend.stop; fi
  if [[ $exit_status != 0 ]]; then docker logs --tail 80 "$node" || true; fi
  if [[ -n "${second_node:-}" ]]; then docker rm -fv "$second_node" >/dev/null; fi
  docker rm -fv "$node" >/dev/null
}

start_first_node() {
  image=elasticsearch:8.5.0
  if ! docker pull "$image"; then
    image=docker.elastic.co/elasticsearch/elasticsearch:8.5.0
    docker pull "$image"
  fi
  node=$(docker run -d -p 127.0.0.1:19200:9200 \
    -e discovery.type=single-node -e xpack.security.enabled=false \
    -e ingest.geoip.downloader.enabled=false -e 'ES_JAVA_OPTS=-Xms1g -Xmx1g' \
    -e cluster.routing.allocation.disk.watermark.low=512mb \
    -e cluster.routing.allocation.disk.watermark.high=256mb \
    -e cluster.routing.allocation.disk.watermark.flood_stage=128mb "$image")
  trap cleanup_node EXIT
  for attempt in {1..90}; do
    if curl -fs --max-time 3 "$base/_cluster/health?wait_for_status=yellow&timeout=1s" | jq -e '.timed_out == false' >/dev/null; then break; fi
    sleep 2
  done
  curl -fsS "$base/" | tee results/node-version.json | jq -e '.version.number == "8.5.0"'
  curl -fsS -X PUT "$base/_template/temporal_eval" -H 'Content-Type: application/json' \
    --data-binary @go/schema/elasticsearch/visibility/index_template_v7.json | jq -e '.acknowledged'
}

# Also creates the TLS identities of the loopback routes.
start_second_node() {
  # Disposable CA and loopback TLS identities. No key material in artifacts.
  (
    cd "$RUNNER_TEMP"
    umask 077
    openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=visibility-test-ca -keyout ca.key -out ca.pem
    for name in trusted untrusted wrongname client; do
      openssl req -new -newkey rsa:2048 -nodes -subj /CN=localhost -keyout "$name.key" -out "$name.csr"
      signer=(-CA ca.pem -CAkey ca.key -CAcreateserial)
      if [[ "$name" == untrusted ]]; then signer=(-signkey "$name.key"); fi
      usage='subjectAltName=DNS:visibility.test\nextendedKeyUsage=serverAuth'
      if [[ "$name" == wrongname ]]; then usage='subjectAltName=DNS:wrong.test\nextendedKeyUsage=serverAuth'; fi
      if [[ "$name" == client ]]; then usage='extendedKeyUsage=clientAuth'; fi
      openssl x509 -req -in "$name.csr" "${signer[@]}" -days 1 -out "$name.pem" \
        -extfile <(printf '%b\n' "$usage")
    done
    openssl verify -CAfile ca.pem -verify_hostname visibility.test trusted.pem
    openssl verify -CAfile ca.pem -purpose sslclient client.pem
  )
  # Independent single-node cluster for the second TLS route.
  second_node=$(docker run -d -p 127.0.0.1:19202:9200 \
    -e discovery.type=single-node -e cluster.name=visibility-second -e xpack.security.enabled=false \
    -e ingest.geoip.downloader.enabled=false -e 'ES_JAVA_OPTS=-Xms512m -Xmx512m' \
    -e cluster.routing.allocation.disk.watermark.low=512mb \
    -e cluster.routing.allocation.disk.watermark.high=256mb \
    -e cluster.routing.allocation.disk.watermark.flood_stage=128mb "$image")
  second=http://127.0.0.1:19202
  for attempt in {1..90}; do
    if curl -fs --max-time 3 "$second/_cluster/health?wait_for_status=yellow&timeout=1s" | jq -e '.timed_out == false' >/dev/null; then break; fi
    sleep 2
  done
  curl -fsS "$second/" | tee results/second-node.json | jq -e '.cluster_uuid != "_na_"'
  test "$(jq -r .cluster_uuid results/second-node.json)" != "$(jq -r .cluster_uuid results/node-version.json)"
  curl -fsS -X PUT "$second/_template/temporal_eval" -H 'Content-Type: application/json' \
    --data-binary @go/schema/elasticsearch/visibility/index_template_v7.json | jq -e '.acknowledged'
}
