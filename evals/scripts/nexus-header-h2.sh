#!/usr/bin/env bash
# Source in the live_business_ids Actions step before namespace-smoke.
set -euo pipefail
[[ "${GITHUB_ACTIONS:-}" == true && "$DBNAME" == temporal_business_ids && "$SQL_HOST" == 127.0.0.1 ]]
(
  umask 077
  mkdir "${RUNNER_TEMP:?}/nexus-header-tls"
  cd "$RUNNER_TEMP/nexus-header-tls"
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=HeaderFixture \
    -addext 'basicConstraints=critical,CA:TRUE' -keyout local.key -out local.pem
  openssl req -newkey rsa:2048 -nodes -subj /CN=frontend -keyout frontend.key -out frontend.csr
  printf 'basicConstraints=critical,CA:FALSE\nsubjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' > extensions
  openssl x509 -req -days 1 -in frontend.csr -CA local.pem -CAkey local.key -CAcreateserial -extfile extensions -out frontend.pem
  openssl verify -purpose sslserver -verify_ip 127.0.0.1 -CAfile local.pem frontend.pem
)
export DYNAMIC_CONFIG="$RUNNER_TEMP/nexus-header-tls/config.yaml"
export EVALS_NEXUS_PREFIX_CASE=true EVALS_NEXUS_H2=true
printf 'nexusoperation.rejectedHeaderPrefixes:\n  - value: ["İ-"]\nnexusoperation.limit.header.size:\n  - value: 8192\n' > "$DYNAMIC_CONFIG"
