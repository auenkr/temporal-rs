set -euo pipefail
[[ $GITHUB_ACTIONS == true && $ACK_TRACE == true && $MATCHING_DRAIN == spaced ]]
export HISTORY_IMPL=go
failed=0
routes=(forward local)
if [[ ${PARTITION_THREE_ACK1:-false} == true ]]; then
  [[ $PARTITION_THREE_CRASH == true ]]
  routes=(forward)
fi
for receiver in go rust; do
  for route in "${routes[@]}"; do
    export PARTITION_THREE_ROUTE="$route" MATCHING_RECEIVER="$receiver"
    export DBNAME="temporal_p3_${receiver}_$route" VISIBILITY_DBNAME="visibility_p3_${receiver}_$route"
    out="../results/$MATCHING_IMPL-$receiver-$route"
    trace="$out.trace"
    echo "partition3 origin=$MATCHING_IMPL receiver=$receiver route=$route"
    bash scripts/setup-postgres.sh "$DBNAME" "$VISIBILITY_DBNAME"
    if ! ../bin/evals run -label go -iterations 1 -out "$out.json" -logs "$out" | tee "$trace"; then
      failed=1
      continue
    fi
    jq -e --arg impl "$MATCHING_IMPL" --arg go "$(realpath "$GO_SERVER")" --arg rust "$(realpath "$RUST_SERVER")" '
      .status == "passed" and (.scenarios | map(.name)) == [env.EVALS_SCENARIO] and
      (.services | keys) == ["frontend","history","matching","worker"] and
      ([.services[].pid] | unique | length) == 4 and
      (.services | to_entries | all(.[]; (if .key == "matching" then $impl else "go" end) as $expected |
         .value.impl == $expected and .value.pid > 0 and .value.executable == (if $expected == "go" then $go else $rust end)))' "$out.json" || failed=1
    require_line() {
      if ! grep -Eq "$1" "$trace"; then
        echo "::error::$route $MATCHING_IMPL to $receiver missing $1"
        failed=1
      fi
    }
    require_line '^pending go->rust run=.* starts=1 completions=1 duplicate=false result=verified$'
    require_line "^matching takeover impl=$receiver pid=[0-9]+ previous=[0-9]+$"
    require_line '^placement same=true '
    if [[ ${PARTITION_THREE_CRASH:-false} == true ]]; then
      require_line '^matching dead pid=[0-9]+ signal=SIGKILL$'
      require_line '^partition3 phase=dead lease=1 (ack=0 sub0=0|ack=1 sub0=1)( |$)'
      if [[ $(grep '^partition3 phase=dead ' "$trace" | cut -d' ' -f3-) != $(grep '^partition3 phase=replaced ' "$trace" | cut -d' ' -f3-) ]]; then
        echo "::error::queue changed before replacement reader load"
        failed=1
      fi
      if [[ $route == local ]]; then
        require_line '^physical .* phase=dead rows=2$'
        require_line '^partition3 phase=dead lease=1 ack=0 sub0=0'
      else
        require_line '^physical .* phase=dead rows=1$'
        require_line '^physical .* phase=dead remaining=.*:2$'
      fi
      require_line '^partition3 phase=final lease=2 '
      if [[ ${PARTITION_THREE_ACK1:-false} == true ]]; then
        for phase in durable dead replaced; do
          require_line "^partition3 phase=$phase lease=1 ack=1 sub0=1( |$)"
          require_line "^physical .* phase=$phase rows=1$"
          require_line "^physical .* phase=$phase remaining=.*:2$"
        done
        require_line '^second FIFO ack .* id=2 watermark=100000 passed=1 '
        require_line '^second FIFO delete .* exclusive=100001 (affected=1 error=<nil>|result=Ok\(Some\(1\)\))'
        if grep -q '^second FIFO ack .* id=1 ' "$trace"; then failed=1; fi
      fi
    fi
    for phase in staged started replaced final; do
      require_line "^partition3 phase=$phase lease=[0-9]+ ack=[0-9]+ sub0="
    done
    if [[ $route == forward ]]; then
      require_line '^first FIFO ack .* id=1 watermark=1 passed=1 '
      require_line '^first FIFO (ack .* forwarded=true |outcome .*result=Forwarded\(Ok)'
      require_line '^first FIFO delete .* exclusive=2 (affected=1 error=<nil>|result=Ok\(Some\(1\)\))'
      require_line '^physical .* phase=started rows=1$'
      require_line '^physical .* phase=replaced rows=1$'
      require_line '^physical .* phase=replaced remaining=.*:2$'
    else
      require_line '^first FIFO ack .* id=2 watermark=0 passed=0 '
      require_line '^first FIFO (ack .* forwarded=false |outcome .*result=Started\(Ok)'
      require_line '^physical .* phase=started rows=2$'
      require_line '^physical .* phase=replaced rows=2$'
      require_line '^second FIFO ack .* id=1 watermark='
      if grep -q '^first FIFO delete ' "$trace"; then failed=1; fi
    fi
    require_line '^second FIFO ack .* id=2 watermark='
    require_line '^second FIFO delete .* exclusive=[0-9]+ (affected=[12] error=<nil>|result=Ok\(Some\([12]\)\))'
    require_line '^physical .* phase=completed rows=0$'
    require_line '^physical .* phase=final rows=0$'
  done
done
exit "$failed"
