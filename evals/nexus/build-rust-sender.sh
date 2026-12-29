# Run after building the unmodified target server, from rust/.
set -euo pipefail
[[ $GITHUB_ACTIONS == true && $NEXUS_AUTOMATIC == true &&
   $NEXUS_RUST_SENDER == true && $RUNNER_TEMP == /* ]]
src=crates/temporal-server/src/services/history/callback.rs
dir="$RUNNER_TEMP/nexus-history-tls"
test "$(grep -Fc 'let mut response = match response {' "$src")" = 1
if [[ ${NEXUS_LOST_ACK:-false} == true ]]; then
  sed -i 's/Some(7243)/Some(17443)/' fixtures/nexus_sender_response.rs
fi
cp "$src" "$dir/callback.rs"
trap 'cp "$dir/callback.rs" "$src"' EXIT
sed -i '/let mut response = match response {/i\        include!(concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/nexus_sender_response.rs"));' "$src"
# Keep the instrumented binary exclusively on the independent sender.
cp "$RUST_SERVER" "$dir/original"
trap 'cp "$dir/callback.rs" "$src"; mv "$dir/original" "$RUST_SERVER"' EXIT
cargo build --locked -p temporal-server
cp "$RUST_SERVER" "$dir/sender"
