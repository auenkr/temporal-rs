#!/usr/bin/env bash
set -euo pipefail
cd "$GITHUB_WORKSPACE/evals"
cache=$GITHUB_WORKSPACE/.go-harness

if [[ $1 == key ]]; then
  rm -rf "$cache"
  state=$(git status --porcelain --ignored --untracked-files=all -- . ../.github/actions/go-harness)
  state+=$(git -C ../go status --porcelain --ignored --untracked-files=all)
  pin=$(git rev-parse HEAD:go)
  actual=$(git -C ../go rev-parse HEAD)
  flags=$(go env GOFLAGS)
  workspace=$(go env GOWORK)
  if [[ -n $state || $actual != "$pin" || -n $flags || -n $workspace || -n ${GOEXPERIMENT:-} ]]; then
    echo 'Bypassing harness reuse for modified sources or custom Go build'
    exit 0
  fi
  {
    git rev-parse HEAD:evals HEAD:go HEAD:.github/actions/go-harness
    sha256sum go.mod go.sum
    echo "$RUNNER_OS $RUNNER_ARCH $ImageOS $ImageVersion"
    go env -json GOVERSION GOOS GOARCH GOAMD64 GOARM64 GOEXPERIMENT CGO_ENABLED \
      CC CXX CGO_CFLAGS CGO_CPPFLAGS CGO_CXXFLAGS CGO_LDFLAGS GOFIPS140 GODEBUG
    cc --version
  } > "$RUNNER_TEMP/go-harness-recipe"
  digest=$(sha256sum "$RUNNER_TEMP/go-harness-recipe")
  echo "key=temporal-harness-${digest%% *}" >> "$GITHUB_OUTPUT"
  exit 0
fi

if [[ -z $KEY ]]; then
  go build -o ../bin/evals ./cmd/evals
  echo 'hit=false' >> "$GITHUB_OUTPUT"
  exit 0
fi

manifest() {
  echo "$KEY"
  (cd "$cache" && sha256sum evals)
}
validate() {
  local info
  [[ -d $cache && ! -L $cache && -f $cache/evals && ! -L $cache/evals && -x $cache/evals &&
     -f $cache/SHA256SUMS && ! -L $cache/SHA256SUMS ]] || return 1
  manifest | cmp - "$cache/SHA256SUMS" || return 1
  info=$(go version -m "$cache/evals") || return 1
  grep -Fxq "$cache/evals: $(go env GOVERSION)" <<< "$info" || return 1
  grep -Fxq $'\tpath\tgithub.com/auenkr/temporal-rs/evals/cmd/evals' <<< "$info" || return 1
  grep -Fxq $'\tbuild\tCGO_ENABLED='"$(go env CGO_ENABLED)" <<< "$info"
}

if [[ $EXACT == true ]] && validate; then
  echo 'Verified cached Go evals harness'
  echo 'hit=true' >> "$GITHUB_OUTPUT"
else
  rm -rf "$cache"
  mkdir "$cache"
  go build -mod=readonly -trimpath -buildvcs=false -o "$cache/evals" ./cmd/evals
  manifest > "$cache/SHA256SUMS"
  validate || { echo '::error::Invalid Go evals harness'; exit 1; }
  echo 'hit=false' >> "$GITHUB_OUTPUT"
fi
install -Dm755 "$cache/evals" ../bin/evals
