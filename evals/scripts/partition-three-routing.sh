set -euo pipefail
[[ $GITHUB_ACTIONS == true && $ACK_TRACE == true && $MATCHING_CROSS_ONLY == true ]]
if [[ $MATCHING_IMPL == rust ]]; then
  echo '{"Replace":{}}' > "$RUNNER_TEMP/unsent.json"
fi
bash evals/scripts/trace-fifo-go.sh
bash rust/fixtures/trace-fifo.sh
source_file="$PWD/go/client/matching/loadbalancer.go"
overlay="$RUNNER_TEMP/partition-three.go"
sed -e '/^import (/a\ "strings"' \
    -e '/if n, ok := testhooks.Get(lb.testHooks, testhooks.MatchingLBForceWritePartition/i\ if strings.HasPrefix(taskQueue.Name(), "pending-swap-p3-") { return taskQueue.NormalPartition(3), 0 }' \
    -e '/if n, ok := testhooks.Get(lb.testHooks, testhooks.MatchingLBForceReadPartition/i\ if strings.HasPrefix(taskQueue.Name(), "pending-swap-p3-") { if _, polled := firstPoll.LoadOrStore(taskQueue.Name(), true); !polled \&\& strings.HasPrefix(taskQueue.Name(), "pending-swap-p3-local-") { return tqlb.forceReadPartition(partitionCount, 3) }; return tqlb.forceReadPartition(partitionCount, 0) }' \
    "$source_file" > "$overlay"
echo 'var firstPoll sync.Map' >> "$overlay"
gofmt -w "$overlay"
test "$(grep -c 'pending-swap-p3-' "$overlay")" = 3
jq --arg file "$source_file" --arg trace "$overlay" '.Replace[$file]=$trace' "$RUNNER_TEMP/unsent.json" > "$RUNNER_TEMP/p3.json"
mv "$RUNNER_TEMP/p3.json" "$RUNNER_TEMP/unsent.json"
balancer=rust/crates/temporal-client/src/matching/balancer.rs
sed -i '/pub fn pick_write(/a\        if queue.name().starts_with("pending-swap-p3-") { return (queue.normal_partition(3), 0); }' "$balancer"
test "$(grep -c 'pending-swap-p3-' "$balancer")" = 1
