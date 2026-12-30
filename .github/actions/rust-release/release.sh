#!/usr/bin/env bash
set -euo pipefail
cd "$GITHUB_WORKSPACE"
files=(server)
features=()
case "$VARIANT" in
  production) files+=(registered.txt) ;;
  worker-batch) features=(--features worker-batch) ;;
  *) echo "::error::Unknown server variant"; exit 1 ;;
esac
cache="$PWD/.rust-release/$VARIANT"

if [[ $1 == key ]]; then
  rm -rf "$cache"
  # The Rust tree includes Cargo.lock, all build scripts, vendor and the API
  # gitlink. The Go pin covers internal and CHASM protos including imports.
  state=$(git status --porcelain --ignored --untracked-files=all -- rust ':!rust/target' go .cargo .github/actions/rust-release)
  for module in go rust/third_party/temporal-api; do
    state+=$(git -C "$module" status --porcelain --ignored --untracked-files=all)
    if [[ $(git -C "$module" rev-parse HEAD) != "$(git rev-parse "HEAD:$module")" ]]; then state+=unpinned; fi
  done
  overrides=$(compgen -e | grep -E '^(RUSTFLAGS|RUSTC|RUSTC_WRAPPER|RUSTC_WORKSPACE_WRAPPER|CARGO_ENCODED_RUSTFLAGS|CARGO_(BUILD|PROFILE|TARGET)_.*|CC|CXX|CFLAGS|CXXFLAGS|LDFLAGS)$' || true)
  if [[ -n $state || -n $overrides || -e .cargo/config || -e .cargo/config.toml || -e ${CARGO_HOME:-$HOME/.cargo}/config || -e ${CARGO_HOME:-$HOME/.cargo}/config.toml ]]; then
    echo "Bypassing Rust release cache for dirty inputs or build overrides ($overrides)"
    exit 0
  fi
  {
    git rev-parse HEAD:rust HEAD:go HEAD:.github/actions/rust-release
    sha256sum rust/Cargo.lock rust/rust-toolchain.toml
    echo "$RUNNER_OS $RUNNER_ARCH $ImageOS $ImageVersion $VARIANT release default-flags ${CARGO_INCREMENTAL:-unset}"
    cd rust
    rustc -vV
    cargo -Vv
    cc --version
  } > "$RUNNER_TEMP/rust-release-recipe"
  digest=$(sha256sum "$RUNNER_TEMP/rust-release-recipe")
  echo "key=temporal-release-$VARIANT-${digest%% *}" >> "$GITHUB_OUTPUT"
  exit 0
fi

manifest() {
  echo "$KEY"
  (cd "$cache" && sha256sum "${files[@]}")
}
validate() {
  local file
  [[ -d $cache && ! -L $cache && -x $cache/server ]] || return 1
  for file in "${files[@]}" SHA256SUMS; do
    [[ -f $cache/$file && -s $cache/$file && ! -L $cache/$file ]] || return 1
  done
  manifest | cmp - "$cache/SHA256SUMS"
}
if [[ $EXACT == true ]] && validate; then
  echo "Verified cached Rust $VARIANT"
  echo hit=true >> "$GITHUB_OUTPUT"
else
  rm -rf "$cache"
  mkdir -p "$cache"
  (
    cd rust
    # Custom target directories and triples can leave an unrelated executable
    # in target/release. Use only the artifact reported by this invocation.
    server=$(cargo build --release --locked -p temporal-server "${features[@]}" \
      --message-format=json-render-diagnostics | jq -er '
        select(.reason == "compiler-artifact" and .target.name == "temporal-server"
          and .target.kind == ["bin"] and .executable != null) | .executable')
    cp "$server" "$cache/server"
    if [[ $VARIANT == production ]]; then
      cargo run --quiet --release --locked -p temporal-server --example implemented_services > "$cache/registered.txt"
    fi
  )
  manifest > "$cache/SHA256SUMS"
  validate
  echo hit=false >> "$GITHUB_OUTPUT"
fi
install -Dm755 "$cache/server" "$DESTINATION"
if [[ $VARIANT == production ]]; then
  install -Dm644 "$cache/registered.txt" bin/registered.txt
  cat bin/registered.txt
fi
