# Tiered replication stream checkpoints

Go pin 6f1263af4e13f70502187053004d4680d582e043. See
go/service/history/replication/stream_sender.go (recvSyncReplicationState,
getTaskPriority and getSendCatchupBeginInclusiveWatermark) and
replication_reader_group.go. The existing Rust receiver already waited for
both priority watermarks. Rust History as sender had only one cursor and
rejected every tiered acknowledgement.

## Sender contract

- history.EnableReplicationTaskTieredProcessing defaults to false.
  Single-stack streams still send unlabelled frames and reject priority
  ACKs. A mode change ends the stream so a reconnect can select new cursors.
- In tiered mode HIGH and LOW scan independently, alternating when both
  are ready. Supported unspecified HistoryV2, activity and transition tasks
  default to HIGH. Both frame and task carry the lane priority. Empty
  frames advance the other scan. Pause and resume affect only their lane.
- Both priority states are required. Validate the inclusive minimum,
  prior persisted and stream-local progress and each lane's sent bound
  before updating the reader. Persist universal immediate scopes in order
  overall minimum, HIGH, LOW. Cleanup reads the first. Remote reader
  progress for failover uses HIGH minus one and HIGH's timestamp.
- A one-scope reader seeds both scans. A canonical three-scope reader
  resumes each lane independently. Single-stack mode uses its minimum.
  Repeated ACKs remain eligible for throttled shard writes.
- The Go receiver advertises namespace isolation even without active
  isolated lanes. The capability bit alone is accepted. The pinned sender
  uses the fixed priority scopes and does not implement isolated lane
  scheduling here. Rust still rejects nonempty isolated ACK state, extra
  scopes, predicate groups and tagged receiver traffic. It cannot safely
  infer retirement from an omitted namespace. No per-namespace isolation,
  Go rate limiter parity or new task conversion support is claimed.

## Focused evidence

[Workflow](../../.github/workflows/history-tiered-ack.yml) uses two separate
Actions jobs with fresh PostgreSQL active and standby stores, one-task
batches, immediate shard writes and transition history disabled. Only
active History changes. The Go standby first establishes a native reader.
Stop standby, create a workflow on shard 1 and read the direct History
stream. After observing both lanes, the harness explicitly ACKs the empty
LOW scan past the HIGH HistoryV2 task. It leaves HIGH at the task ID.
This split ACK is synthetic. The initial and final ACKs come from Go.
Read the actual shard protobuf for reader 8589934593, close the shard,
reopen the stream and require the same protobuf task and three unchanged
positions. Restart Go standby and require exact local history equality
with redirection disabled plus an advanced durable minimum.

[Run 52744834546](https://github.com/auenkr/temporal-rs/actions/runs/52744834546)
at 0005e63da passed both service comparisons and all five focused Rust
tests. The jobs failed only at rustfmt. Commit 4b736a28e applied the
runner diff and [formatting 52746684821](https://github.com/auenkr/temporal-rs/actions/runs/52746684821)
passed. The earlier YAML validation failure 52744738154 started no jobs.

| Active History | Epochs | Overall and HIGH | LOW | Native next | Events |
| --- | --- | ---: | ---: | ---: | ---: |
| [Go](https://github.com/auenkr/temporal-rs/actions/runs/52744834546/artifacts/18238234908) | 1 to 2 | 1048581 | 1048584 | 2097152 | 2 |
| [Rust](https://github.com/auenkr/temporal-rs/actions/runs/52744834546/artifacts/18238453038) | 1 to 2 | 1048581 | 1048582 | 2097152 | 2 |

The first LOW bound past the held task differed between jobs. The check
compares each sender's exact emitted position to its own SQL checkpoint
before and after reacquisition. Neither skipped the held task. HIGH ahead
of LOW, failover ID and time, pause decoding, mode mismatches, malformed
bounds and isolation rejection have unit coverage. A real LOW payload,
live flow-control stalls, dynamic reconfiguration, Rust standby and
default flush timing were outside this focused run.

## Isolated ACK investigation and paused empty scans

At the same Go pin, `stream_receiver.go` folds isolated member watermarks into the
overall minimum. The sender's legacy path and `replication_reader_group.go` both
persist the supplied overall, HIGH and default LOW values, not the member map.
The receiver may therefore send an overall position below both priority positions.
An absent map key does not prove retirement (see the SyncReplicationState proto).
Do not discard the map, raise cleanup to the priority minimum, or resume member
traffic from the default LOW position. Until there is a lane lifecycle, Rust
continues rejecting nonempty member state, extra scopes, predicate groups and
tagged traffic. Capability-only ACKs still work.

The adjacent safe change is flow control. Go's `stream_sender.go` calls Wait for a
converted payload, not for an empty scan. Rust now allows a paused lane to skip
other-priority tasks and report its bound. It stops before converting a matching
task, without advancing its cursor or repeatedly querying it, until resume.
This is conservative for tasks which conversion would filter out. It does not
implement Go's rate limiter or claim a live LOW payload test.

With `TIERED_PAUSE_LOW=true` the focused workflow pauses LOW in the split ACK,
waits for SQL, signals the same workflow, then requires empty LOW progress past
the new HIGH task before resuming. Both HIGH tasks must replay protobuf-equal
after shard reacquisition, followed by native standby convergence on three events.
Run [52747812250](https://github.com/auenkr/temporal-rs/actions/runs/52747812250)
on 5b3df3938 passed Go (LOW 1048584 to 1048587 past signal 1048586). Rust also
advanced LOW (1048582 to 1048587) but the original task changed on replay.
Go's XDC cache returns the version history captured with the batch; Rust rereads
the branch after the signal. For tiered HistoryV2 with one version, no base and
no successor, 9f419b7f3 uses the validated task's final event ID instead of the
later branch tip. Polling, single-stack and complex histories are unchanged.

Rust-only [52749712290](https://github.com/auenkr/temporal-rs/actions/runs/52749712290)
on 9f419b7f3 passed the comparison, five sender tests and formatting. LOW moved
from 1048582 to 1048587 past HIGH signal 1048586. Overall and HIGH stayed at
1048581 through epoch 1 to 2; the Go standby then acknowledged 2097152 with
three matching events, the same final position and event count as the Go control.
The workflow is manual again with both senders enabled.

## Replacement of the active History sender

Set `swap_sender=true` in the same workflow. The default still closes only the
shard. Replacement isolates the active History process, verifies its executable,
kills it after the split ACK is durable, then verifies the other binary owns
port 7234. Active Frontend, Matching and Worker remain running. The Go standby
stays down until both HIGH tasks replay and the three SQL positions match.

Pinned Go's raw_task_converter.go attaches SerializeReplicationTask output.
Rust now attaches the original persisted task information on tiered HistoryV2
frames before applying the frame priority. The probe checks the raw identity,
type and visibility time, then compares the full protobuf on replay. A cold Go
replacement has no XDC cache: GetXDCCacheValue reads the current branch through
the signal (event 3), not the original start batch tip (event 2). Only for that
direction and the first task, the expected single version item ends at 3.
The underlying raw range, event blobs, and entire signal task must still match.
Go to Rust compares both tasks exactly. No isolated lane support was enabled.

[Run 52752327944](https://github.com/auenkr/temporal-rs/actions/runs/52752327944)
on c934b6935 passed both replacements, focused sender tests and formatting.
From epoch 1 to 2, Go to Rust retained [1048582, 1048582, 1048587] and Rust
to Go retained [1048581, 1048581, 1048587]. Both Go standbys converged on
three events and acknowledged 2097152. The run used the branch-only push
trigger with replacement enabled; the final manual selector was not rerun.

## Warm versus cold HistoryV2 replay

The earlier distinction is about cache lifetime, not the sender language.
Pinned Go's `getVersionHistoryAndEvents` uses the write-time version items
from `getEventsFromCache` on a hit. On a miss `getBranchToken` calls
`GetXDCCacheValue` on current mutable state. The raw task's event interval
still bounds the history read. Closing a shard does not empty the host's
cache; replacing the process does.

Rust now uses the existing execution manager's write-side XDC cache instead
of unconditionally truncating to the task boundary. Persistence validation
still runs first. For a single-version tiered HistoryV2 batch without a base
or successor, use the cached tip only for the same run, first ID, version,
exclusive end, encoding and exact event bytes, with the expected cached
version endpoint. Missing, expired or mismatched evidence leaves the durable
branch tip intact. This does not enable isolated ACKs or change task bounds,
polling, single-stack streams, or multi-batch and fork handling.

The manual probe now supports `restart_sender=true` (same implementation)
or `swap_sender=true` (opposite implementation, takes precedence). Both
first close the shard and require exact warm replay, then replace History
and require a second epoch increase with the same split checkpoint. Cold
replay must change only the first version item's endpoint from 2 to 3.
Both event payloads, raw ranges [1,3) and [3,4), and signal metadata remain
unchanged. Neither option is required for the original warm-only control.

[Run 52754716784](https://github.com/auenkr/temporal-rs/actions/runs/52754716784)
on b51d6b936 passed Go to Go, Rust to Rust and Go to Rust, five focused
sender tests and formatting. All three observed tip 2 then 3, held HIGH
at 1048581 through epochs 1, 2 and 3 and converged on three events with
native ACK 3145728. Rust to Go was not repeated with the added warm step.
The temporary three-job push matrix was removed after verification.

[Run 52756712304](https://github.com/auenkr/temporal-rs/actions/runs/52756712304)
on 3b5d4c875 closes the Rust to Go warm-replay case. Dispatch with
`initial_sender=rust` and `swap_sender=true` for just this direction;
`initial_sender=both` remains the default. The Rust warm replay and Go
cold replay retained [1048581, 1048581, 1048587] across epochs 1, 2 and 3.
Both HIGH tasks replayed, with only the expected cold version tip change
from 2 to 3. The Go standby's three events matched exactly. The probe now
requires the final minimum past the signal, not just the start task, and
checks all three durable positions in the replacement epoch. All reached
3145728 past signal 1048586. Five sender guard tests and formatting passed;
no sender change or guard relaxation was needed.

## Delayed duplicate ACKs after handover

Dispatch `duplicate_ack=true` to select both swaps by default. The probe saves
the original LOW resume request, including timestamps, before closing the shard.
After warm replay and process replacement it waits for both HIGH tasks and a
strictly newer empty LOW bound. It sends the saved ACK twice on the new stream
and follows it with a LOW-only advance. Observing that last write in SQL is
the ordering check: simply reading the previous checkpoint after Send would
also pass if the sender had not yet read either duplicate.

Pinned Go's recvSyncReplicationState processes equal positions through the
reader update path. Rust also allows equality at the durable floor. This case
does not send a lower position or infer retirement from missing isolated lanes.
No rewind, unsent-bound or isolation guards were changed.

[Run 52759088826](https://github.com/auenkr/temporal-rs/actions/runs/52759088826)
on 04255773c passed Go to Rust and Rust to Go. At epoch 3 LOW advanced from
1048587 to 3145728 while overall and HIGH stayed at 1048582 and 1048581
respectively by direction. Both native standbys matched all three events
and advanced every position to 3145728 past signal 1048586. Formatting and
five sender tests passed. No runtime divergence was observed.

## Forced LOW workflow snapshots

With transition history disabled, pinned Go's workflow/task_generator.go
creates a forced LOW SyncWorkflowState task for a closed workflow requested
through GenerateLastHistoryReplicationTasks. replication/raw_task_converter.go
checks completion, sanitizes the snapshot and includes the force flag, the
close transfer ACK derived from the local transfer queue, and raw task info.
Rust already generated this task but the stream rejected it. The tiered
sender now uses the existing state converter and carries the persisted force
flag and original task on the wire. Only equal-shard, explicitly LOW, forced
workflow state is enabled here. Target filtering still applies. No mapped,
single-stack, HSM, isolated lane or Rust receiver support was added.

Dispatch `closed_state=true` instead of the split replay probe. The Go
standby first applies the termination, then stops. Generate a migration
task targeted at standby. The direct History stream checks LOW priority,
the source task, identity, version, target, force, sanitized transaction
and close IDs, terminated state and next event ID. HIGH must scan past the
task without sending it. Disconnect without acknowledging and verify the
prior three positions before restarting standby. The native reader must
advance all three past the task with identical local history. This tests
an already-closed replica, not recovery of missing workflow state.

[Run 52761440439](https://github.com/auenkr/temporal-rs/actions/runs/52761440439)
on c37c71fc3 passed both senders, five sender tests and formatting. Both
emitted LOW task 1048590 with force true, close transfer ACK false and
next event 4. All three positions moved from 1048590 to 1048591 in epoch
1 with exactly three events. The close transfer ACK is observed, not
hard-coded: it depends on transfer queue progress.

## Forced LOW snapshots across unequal shard counts

Pinned Go's `stream_sender.go:shouldProcessTask` hashes namespace and workflow
using the client shard count before checking target clusters and namespace
membership. It does not exclude SyncWorkflowState. Rust already checks the
stream shard pair and, for unequal counts, verifies the source hash and skips
non-owning destinations before conversion. Removing the equal-count condition
only for forced, explicitly LOW, tiered SyncWorkflowState reuses those checks.
Completed-state validation, target filtering, unsupported mapped transitions,
single-stack and isolation guards remain unchanged.

Dispatch `mapped_closed_state=true` for four jobs. Both implementations use
four source shards and a Go standby. The probe verifies both reported shard
counts and selects a workflow mapping 3/4 to 1/2 or 1/4 to 5/8. In the latter
case, reader 1/8 must begin at or before the task, advance both lane bounds
past it without a payload, then durably acknowledge it on native reconnect.
The receiving reader's SQL positions are checked on the source shard using
the actual destination reader ID, not a fixed shard-1 checkpoint.

[Run 52763441459](https://github.com/auenkr/temporal-rs/actions/runs/52763441459)
on 6c3201af2 passed all four comparisons, formatting and five focused sender
tests in both Rust jobs. All owners received forced LOW task 1048590 and
advanced all three positions from 1048590 to 1048591 in epoch 1 with three
unchanged events. Both 1/8 siblings emitted no payload and reached 1048591
on both scans and all three native ACK positions.

## Applying a forced LOW snapshot to a missing run

Go pin 6f1263af4e13f70502187053004d4680d582e043:
`executable_workflow_state_task.go` passes the namespace, snapshot, source
cluster, force flag and close-transfer ACK to ReplicateWorkflowState. Rust's
stream receiver previously rejected this payload even though the History
engine already supported bounded remote backfill. It now invokes that engine
for equal-shard, forced LOW completed workflow snapshots before sending the
batch ACK. It checks the raw task identity, priority, destination, run,
version tip, shard ownership and active global namespace. Failed validation
or application exits without advertising that batch's progress. Mapped
snapshots, isolated lanes and unsupported engine shapes remain guarded.

Use `snapshot_backfill=true` for a pinned Go sender with Go and Rust receivers
in separate disposable clusters. Unlike the existing closed-state comparison,
the standby stops before workflow creation. The direct reader observes both
HIGH history tasks and the LOW snapshot. A synthetic split ACK advances HIGH
past the termination while leaving LOW exactly at the snapshot ID. The probe
checks that no execution row exists on standby and verifies the split in SQL
before starting the native receiver. This forces reconstruction without HIGH
redelivery. Success requires a native minimum past the snapshot and exact
three-event history equality with cross-cluster redirection disabled.

Run [52765424627](https://github.com/auenkr/temporal-rs/actions/runs/52765424627)
on f54a78a3a passed both applications and three receiver tests; only rustfmt
failed. The follow-up applied the runner diff and added a source guard test.

[Run 52766889723](https://github.com/auenkr/temporal-rs/actions/runs/52766889723)
on f638b3001 passed both receivers, four focused Rust tests and formatting.
In both jobs the missing run was restored with three events, and epoch 1
positions moved from [1048590, 1048591, 1048590] to [1048591, 1048591,
1048591]. This verifies a terminated root with transition history disabled,
not general recovery of all workflow types or failure retry policies.

## Mapped LOW-only receiver backfill

Use both `snapshot_backfill=true` and `mapped_closed_state=true`. Pinned
Go's ExecutableWorkflowStateTask selects the destination by namespace and
workflow, not the source shard number. Rust now admits SyncWorkflowState
through the mapped source check using its raw identity. That identity must
match the snapshot, hash to the sending shard under the source count and
hash to the receiving shard under the destination count. The existing
forced LOW, completed-state, namespace, version, target and isolation checks
still apply. No other mapped payload was enabled.

The synthetic HIGH ACK must be checked against the actual source shard and
destination reader ID. The probe waits for that pair before stopping standby,
then verifies an absent execution before reconnect and exactly one SQL row
across all standby shards with next event ID 4 after reconstruction.

[Run 52768886781](https://github.com/auenkr/temporal-rs/actions/runs/52768886781)
on 1869c6c94 passed all four jobs, formatting and focused receiver tests.
With a Go sender, Go and Rust both restored 3/4 to 1/2 and 1/4 to 5/8.
Each reproduced the three events and advanced epoch 1 positions from
[1048590, 1048591, 1048590] to [1048591, 1048591, 1048591]. In both 4 to 8
jobs sibling 1/8 scanned past the snapshot on both lanes without a payload,
acknowledged 1048591 on all scopes and stored no copy of the run.

## Existing standby snapshots across receiver replacement

Dispatch `existing_snapshot=true`. With transition history disabled, pinned
Go's `ndc/workflow_state_replicator.go` compares the last version history
items of an existing run. A mismatch returns RetryReplication using the
local tip and an empty end. A match synchronizes HSMs; this fixture has none.
Rust already matched these cases. The probe captures the Go sender's forced
LOW snapshot and waits for native receipt. A new independent root reuses
the workflow ID after termination. Direct ReplicateWorkflowState calls then
exercise duplicate, synthetic stale tip (2/1 instead of 3/1), duplicate on
the old run, both before and after replacing just standby History. The
synthetic mismatch tests the RPC, not stream retry or DLQ handling.

[52771524549](https://github.com/auenkr/temporal-rs/actions/runs/52771524549)
on e4efb8d55 passed Go to Rust but Rust as initial receiver stopped before
ACK on the new root: "unrelated or reset continuation ancestry". Go NDC's
transaction_manager_new_workflow.go and WorkflowHappensAfter compare version
and then last running clock. For a newer root and closed owner Go creates
as current. Rust now permits the same-version active source's initial
start/schedule batch over an independent terminated root with a strictly
older positive clock, a single branch and no continuation, parent, reset
base or transition history. UpdateCurrent checks the prior run and version.
Other cases retain the ancestry path; no snapshot mismatch guard changed.

[52773906972](https://github.com/auenkr/temporal-rs/actions/runs/52773906972)
on c248d53b6 passed both replacement directions, formatting and four receiver
tests. Both implementations returned OK, Aborted with RetryReplicationFailure
from 3/1 to 0/0, then OK. After every call both local histories matched,
the running successor retained ownership and the execution, current, old
history tree and node row identities were unchanged within each phase.

## Reuse after completion and failure

Pinned Go's NDC new-workflow transaction checks whether the current run is
running, not whether its status is Terminated. Rust's root replacement path
previously excluded Completed and Failed. It now admits those two statuses
under the existing same-version, strictly newer clock and conditional
UpdateCurrent checks. A recorded successor ID also blocks this independent
root path. No running, continued-as-new, canceled, timed-out, reset or
cross-version replacement behavior was added.

Dispatch `existing_snapshot=true` and `reuse_outcomes=completed_and_failed`
or select either outcome individually. Termination remains the default.
The workflow task returns the run ID as its result or as details of a
non-retryable application failure. The probe verifies the exact old history,
including that payload, and the newer running owner before and after
replacing standby History. The stale RPC uses a synthetic 4/1 tip against
the real 5/1 tip; the retry detail must identify the stored tip.

[Run 52775863467](https://github.com/auenkr/temporal-rs/actions/runs/52775863467)
on 179bce411 passed both statuses in both replacement directions, formatting
and four receiver tests in each Rust-first job. All three positions advanced
from 1048596 to 1048597 with five events. Each receiver returned OK, Aborted
with retry from 5/1 to 0/0, then OK without changing the checked SQL rows
or displacing the new run. The earlier termination case was not rerun.

## Reuse after cancellation and timeout

Pinned Go's NDC new-workflow transaction uses the same newer-clock and
non-running-owner rule for Canceled and TimedOut. Rust already rebuilt
both close events but excluded their statuses from independent root reuse.
The two statuses now pass the same closed-root checks; a linked timeout
successor, continued-as-new, running owner, reset, cross-version or older
clock still cannot use this path.

Use `existing_snapshot=true` and `reuse_outcomes=canceled_and_timed_out`
or select `canceled` or `timed_out` individually. Cancellation is requested
before polling the first workflow task. The worker acknowledges it with
the run ID in the cancellation details. Timeout uses a five-second execution
deadline without polling and requires a timeout event with no new run ID.

[Run 52778223295](https://github.com/auenkr/temporal-rs/actions/runs/52778223295)
on b807cc7f7 passed both receiver replacement directions for both statuses,
formatting and four receiver tests in each Rust-first job. Cancellation
preserved six events and advanced all cursors from 1048599 to 1048600.
Timeout preserved three events and advanced from 1048590 to 1048591.
Replaying the old snapshot before and after replacement returned OK,
Aborted with retry from 6/1 (canceled) or 3/1 (timed out) to 0/0, then OK.
Both local histories, the checked SQL rows and the newer owner were unchanged.
