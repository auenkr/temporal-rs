# Each draw uses a fresh cluster and schema. Stop on the first shared physical queue.
set -euo pipefail
[[ $GITHUB_ACTIONS == true && $ACK_TRACE == true && $MATCHING_DRAIN == spaced ]]
export HISTORY_IMPL=go
failed=0
for draw in {1..16}; do
  export DBNAME="temporal_ack_$draw" VISIBILITY_DBNAME="temporal_visibility_ack_$draw"
  out="../results/$MATCHING_IMPL-$draw"
  bash scripts/setup-postgres.sh "$DBNAME" "$VISIBILITY_DBNAME"
  ../bin/evals run -label go -iterations 1 -out "$out.json" -logs "$out" | tee "$out.trace"
  jq -e --arg impl "$MATCHING_IMPL" --arg go "$(realpath "$GO_SERVER")" --arg rust "$(realpath "$RUST_SERVER")" '
    .status == "passed" and (.scenarios | map(.name)) == [env.EVALS_SCENARIO] and
    (.services | keys) == ["frontend","history","matching","worker"] and
    ([.services[].pid] | unique | length) == 4 and
    (.services | to_entries | all(.[]; (if .key == "matching" then $impl else "go" end) as $expected |
       .value.impl == $expected and .value.pid > 0 and .value.executable == (if $expected == "go" then $go else $rust end)))' "$out.json"
  grep -Eq '^pending go->rust run=.* starts=1 completions=1 duplicate=false result=verified$' "$out.trace"
  # Keep SQL failures sticky while collecting both acknowledgements.
  for expected in 'started rows=1' 'completed rows=0' 'final rows=0'; do
    if ! grep -Eq "^physical .* phase=$expected$" "$out.trace"; then
      echo "::error::draw $draw expected $expected"
      failed=1
    fi
  done
  if grep -q '^placement same=true ' "$out.trace"; then
    test "$(grep -c '^first FIFO ack ' "$out.trace")" = 1
    grep -Eq '^first FIFO ack .* id=[12] watermark=' "$out.trace"
    grep -Eq '^second FIFO ack .* id=[12] watermark=' "$out.trace"
    grep -Eq ' FIFO delete .* exclusive=' "$out.trace"
    exit "$failed"
  fi
done
echo '::error::No same-partition pair within 16 natural draws'
exit 1
