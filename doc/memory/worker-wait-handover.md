# Read-only WaitHandover binding

The [stock Worker inventory](worker-watermarks.md) lists two migration
waits. This follows [WaitReplication](worker-wait-replication.md) on
`7d982c3fc`. In migration/handover.rs the workflow normally enters
handover before this check and updates the active cluster afterward.
Neither write is present in the scoped registries.

## Pinned behavior

Go `6f1263af4e13f70502187053004d4680d582e043` implements WaitHandover and
checkHandoverOnce in service/worker/migration/activities.go. The status
request filters for one remote cluster. Its caller is the namespace at API
priority. WaitReplication uses system/preemptable priority.

* Inspect every report for remote progress in response order. Missing
  progress fails the attempt even when another report for the same shard
  has progress. This happens before the shard-count check.
* Retain the report with the greatest acknowledged task ID for each shard.
  Equal IDs keep the first report. Compare the distinct count with ShardCount.
* A missing namespace entry can be a cache delay. Wait for it. A present
  entry is ready when its handover task ID minus the acknowledgement is
  nonpositive using signed Go arithmetic. Every shard must be ready.
* Sleep one second, heartbeat without details and reread while waiting.
  The evaluation records calls and heartbeat observations per dispatch.

## Integration and limits

Add the wait_handover module alongside wait_replication in global/migration.rs.
Keep the shared poll_status helper in wait_replication.rs and the existing
watermark registration helper. Keep the combined count and list providers.
The test harness needs the development test-dispatch feature. The dedicated
and default registries are isolated from startup. The Rust binding also
requires the payload namespace to match the validated activity namespace
before issuing an API-priority read. This deliberately restricts the eval
provider to its own namespace.

The Go SDK test environment registers the pinned activity sets. Queue labels
follow the pinned source. Rust dispatches through scoped registries. Both
use recording History services. No remote calls, live Worker polling,
namespace state transitions or stock activation occur. Rust cancellation
during sleep stops the read loop immediately. Go cancellation timing,
live heartbeat transport for this provider, readiness metrics, logs and
optional incomplete-handover lifecycle events are outside this comparison.

## Evidence

[Run 52531310300](https://github.com/auenkr/temporal-rs/actions/runs/52531310300)
passed on `a6d262379c44e557521c333a742758569683728d` after runner formatting.
Artifact 18149108641 includes both traces, the pin and the final format patch.
All 56 rows matched byte for byte across 14 cases and four registration
routes. Lag, cache delay, one lagging shard among two, the first-report
tie with absent namespace information and a delayed service error each
required two reads and one heartbeat. Immediate equality, ahead, both
orders of unequal duplicates and a ready first report on a tie required
one read. Missing progress, missing progress on a duplicate, wrong distinct
count and immediate Unavailable matched retryable Go failures.

The server worker-batch check and nine Rust tests passed across isolation,
WaitReplication and WaitHandover. Two live WaitReplication tests stayed
ignored. [Initial run 52530291200](https://github.com/auenkr/temporal-rs/actions/runs/52530291200)
used a ready default report in the cancellation control. Selecting lag
explicitly verified cancellation at 500 ms of paused time after one read.
