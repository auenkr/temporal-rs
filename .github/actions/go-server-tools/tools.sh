#!/usr/bin/env bash
set -euo pipefail
export CGO_ENABLED=0
cache="$GITHUB_WORKSPACE/.go-server-tools"
cd "$GITHUB_WORKSPACE/go"
if [[ $1 == key ]]; then
  rm -rf "$cache"
  # Dirty sources and custom flags must use the caller's local build.
  state=$(git status --porcelain --untracked-files=all --ignored)
  pin=$(git -C .. rev-parse HEAD:go)
  if [[ -n $state || $(git rev-parse HEAD) != "$pin" || -n $(go env GOFLAGS) || -n $(go env GOWORK) ]]; then
    echo 'Bypassing cache for modified sources, flags or workspace'
    exit 0
  fi
  {
    git rev-parse HEAD 'HEAD^{tree}'
    go env -json GOVERSION GOOS GOARCH GOAMD64 GOARM64 GOEXPERIMENT CGO_ENABLED
    sha256sum go.mod go.sum
    (cd "$GITHUB_ACTION_PATH" && sha256sum action.yml tools.sh)
  } > "$RUNNER_TEMP/go-server-recipe"
  digest=$(sha256sum "$RUNNER_TEMP/go-server-recipe")
  echo "key=temporal-tools-${RUNNER_OS}-${RUNNER_ARCH}-${digest%% *}" >> "$GITHUB_OUTPUT"
  exit 0
fi

if [[ -z $KEY ]]; then
  cd "$GITHUB_WORKSPACE"
  go -C go build -o "$(realpath -m "$SERVER_OUT")" ./cmd/server
  go -C go build -o "$(realpath -m "$SQL_OUT")" ./cmd/tools/sql
  echo 'hit=false' >> "$GITHUB_OUTPUT"
  exit 0
fi

validate() {
  local file pkg info
  [[ -d $cache && ! -L $cache && -f $cache/SHA256SUMS ]] || return 1
  (cd "$cache" && sha256sum server sql | cmp - SHA256SUMS) || return 1
  for file in server sql; do
    [[ -f $cache/$file && ! -L $cache/$file && -x $cache/$file ]] || return 1
    pkg=server
    if [[ $file == sql ]]; then pkg=tools/sql; fi
    info=$(go version -m "$cache/$file") || return 1
    grep -Fxq "$cache/$file: $(go env GOVERSION)" <<< "$info" || return 1
    grep -Fxq $'\tpath\t'"go.temporal.io/server/cmd/$pkg" <<< "$info" || return 1
    grep -Fxq $'\tbuild\tCGO_ENABLED=0' <<< "$info" || return 1
  done
}
if [[ $EXACT == true ]] && validate; then
  echo 'Verified cached Go server and SQL tool'
  echo 'hit=true' >> "$GITHUB_OUTPUT"
else
  rm -rf "$cache"
  mkdir -p "$cache"
  go build -mod=readonly -trimpath -buildvcs=false -o "$cache/server" ./cmd/server
  go build -mod=readonly -trimpath -buildvcs=false -o "$cache/sql" ./cmd/tools/sql
  (cd "$cache" && sha256sum server sql > SHA256SUMS)
  validate || { echo '::error::Go tool validation failed'; exit 1; }
  echo 'hit=false' >> "$GITHUB_OUTPUT"
fi
cd "$GITHUB_WORKSPACE"
install -Dm755 "$cache/server" "$SERVER_OUT"
install -Dm755 "$cache/sql" "$SQL_OUT"
