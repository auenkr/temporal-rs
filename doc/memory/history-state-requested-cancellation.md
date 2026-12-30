# Client cancellation during snapshot backfill

Dispatch `history-state-backfill.yml` with `cancellation=true` to
compare worker-command cancellation with client requests before and
during the first workflow task. All cases cover standalone roots and
all two-run and three-run Continue-As-New orders.

At Go pin `6f1263af4e13f70502187053004d4680d582e043`,
`service/history/api/requestcancelworkflow/api.go` checks the first
run ID and treats repeated cancellation requests as successful.
`service/history/workflow/mutable_state_impl.go` sets CancelRequested
when applying the event. The client request ID is active-side metadata
and does not appear in the history event.

Wait until task 2 is scheduled to avoid racing continuation backoff.
Send the same request twice with the first run ID. Exactly one request
at event 3 carries the reason and identity. Task start 4 and completion
5 still reference schedule 2. Close 6 references completion 5 and
retains the worker payload. The command-only control closes at 5.

The new paths require attempt one without cron, retry policy, fork or
successor. The client request cannot identify an initiating workflow.
Existing predecessor and current-owner checks apply.

[Actions run 52836577310](https://github.com/auenkr/temporal-rs/actions/runs/52836577310)
on `7cd6df142` passed formatting, 19 Rust tests and all four paired
jobs. Each receiver verified 18 orders and 46 run histories. Duplicate
snapshots preserved the cancellation flag and branches without another
fetch. Stale replay returned Aborted with storage and ownership intact.

## Cancellation during task execution

The `started-requested-canceled-tail` case holds the token for task
start 3 while sending the same request twice. Go buffers the request.
Complete this task without commands. As described by the scheduling
logic in `service/history/api/respondworkflowtaskcompleted/api.go`,
buffered events cause a follow-up workflow task.

The final history contains completion 4, one client request at 5 and
schedule 6 in the same batch. The worker starts at 7 and completes at
8 with the cancel command. Close 9 must reference completion 8.
Rust validates the flushed batch and both task links. Snapshots with
unflushed events or retry ancestry remain
outside this path. Use the existing `cancellation` dispatch input as
this workflow has reached GitHub's 25-input limit.

[Actions run 52838077244](https://github.com/auenkr/temporal-rs/actions/runs/52838077244)
on `885a20114` passed formatting, 20 Rust tests and all six paired
jobs. Each receiver checked 27 orders and 69 run histories. Duplicate
requests yielded one event. Duplicate snapshots preserved branches
and the request flag without refetching. Every stale replay returned
Aborted without changing storage or current ownership.

## External workflow requests

The same `cancellation=true` input includes `external-canceled-tail`
and `started-external-canceled-tail`. Use a separate Go workflow in
the same namespace to issue RequestCancelExternalWorkflowExecution
against the exact target run. Wait for the sender's acknowledgement
before completing a held target task. Check that initiation 5 and the
acknowledgement name the same target. Only the target chain is sent
through snapshot recovery.

At the same pin, `service/history/transfer_queue_active_task_executor.go`
passes the sender workflow and run, initiating event ID, reason and
`history-service` identity to History. The cancellation request records
this origin at event 3 or 5 depending on whether the task has started.
The sender is independent of the target's first run and predecessor.
The receiver checks origin fields against the target identifiers without
requiring the sender to be replicated first. It does not verify the
sender's history remotely. Parent-close requests use separate checks
below. Snapshots containing unflushed events remain excluded.

[Actions run 52839527393](https://github.com/auenkr/temporal-rs/actions/runs/52839527393)
on `d3bad11e8` passed formatting, 21 Rust tests and ten paired jobs.
Each receiver checked 45 delivery orders and 115 run histories, including
18 orders and 46 histories with external requests. Duplicate delivery
preserved the cancellation flag, full history and branch without another
fetch. Stale replay returned Aborted with storage and ownership intact.

## Direct parent-close cancellation

At Go pin `6f1263af4e13f70502187053004d4680d582e043`, the inline
REQUEST_CANCEL handler in `service/history/transfer_queue_active_task_executor.go`
sets the child-only flag, the child's first run ID and the parent
execution. It leaves the external initiation ID and reason unset.
`service/history/api/requestcancelworkflow/api.go` checks the first
run and the parent. The child start still records the nonzero ID and
version of the parent's StartChildWorkflowExecutionInitiated event.

With `cancellation=true`, the two parent cases start a Go child with
REQUEST_CANCEL, verify the parent history, then terminate the parent
before or during the final child run's first workflow task. Wait for the
child's persisted cancellation flag before completing a held task. Only
the child chain is sent to the receiver.

The exception requires a child in the same namespace as its parent.
The request sender must match the immediate parent in the start and
snapshot. For direct children this is also the root. The child-start
initiation ID and version must match across both records. The
cancellation itself has zero initiation ID, empty cause and
history-service identity. Apart from the application and run-timeout
retries and recurring children below, other retry and cron chains,
requests from the system policy workflow and unflushed buffers remain
outside this case. The receiver does not fetch the parent history.

[Initial comparison](https://github.com/auenkr/temporal-rs/actions/runs/52841280393)
passed on Go but Rust rejected both child histories. The transfer
executor's `createFirstWorkflowTask` issues a separate ScheduleWorkflowTask
RPC after creating the child. A singleton start batch therefore has
zero backoff in this case. Select the separate child-start validator
only for the first child run. Keep the positive backoff check for
the ordinary delayed-start path.

[Actions run 52842695256](https://github.com/auenkr/temporal-rs/actions/runs/52842695256)
on `741b35fcc` passed formatting, 22 Rust tests and all 14 paired jobs.
Each receiver verified 47 delivery scenarios and 117 run histories.
Both parent-close cases retained the parent and root IDs, initiation
version, cancellation flag and current child after duplicate and stale
delivery. Neither replay fetched history again.

## Parent close after Continue-As-New

At the same Go pin, `service/history/workflow/mutable_state_impl.go`
copies parent and root execution information, including the original
child initiation ID and version, into each workflow continuation.
The transfer executor addresses the child by workflow ID and supplies
the initial child run as `FirstExecutionRunId`. The parent can therefore
cancel the final run without knowing its run ID.

The `cancellation=true` parent cases also exercise both two-run orders
and every three-run order. The first run uses separate child scheduling.
Subsequent starts must be workflow-initiated and retain the original
parent and root. Only the terminal cancellation may become current.
Linked predecessors use bypass-current writes. When the tail arrives
first, its recorded predecessor can identify one missing intermediate
if its parent ancestry matches and the incoming first run names that
intermediate. Stored neighbors must agree on the chain and parent.

[Actions run 52844561340](https://github.com/auenkr/temporal-rs/actions/runs/52844561340)
on `ed4e5226d` passed formatting, 22 Rust tests and all 14 paired jobs.
Each receiver covered 63 orders and 161 histories, including 18 orders
and 46 histories for parent close. Both task states passed tail-first
delivery `[2 0 1]`. Duplicate and stale replays preserved ancestry,
history branches and current ownership without another fetch.

## Nested parent close

At Go `6f1263af4e13f70502187053004d4680d582e043`,
`service/history/transfer_queue_active_task_executor.go:1175` takes the
child's root from the parent's persisted root. At line 2275 the cancel
request instead names the immediate parent. `workflow/mutable_state_impl.go:6730`
copies both identities separately through Continue-As-New.

The nested fixtures start a root, middle child and leaf, terminate the
middle child and wait for cancellation before cleaning up the root.
Only leaf snapshots are replicated. The receiver checks each ancestor
against the start and stored metadata, including across linked runs.
Both identifiers must agree for a direct parent or both must differ
for a nested one. Neither ancestor can name a known leaf run. A distinct
root cannot authorize cancellation. This checks consistency without
fetching or independently reconstructing either ancestor's history.

[Focused cancellation run 52846214678](https://github.com/auenkr/temporal-rs/actions/runs/52846214678)
on `24f67e8b3` passed 22 Rust tests and all 18 comparison jobs. Each
receiver checked 81 orders and 207 run histories. Nested cancellation
accounted for 18 orders and 46 histories per receiver, before and during
a started task. Both receivers retained the terminal leaf after duplicate
and stale deliveries, including tail-first order `[2 0 1]`.

## Parent close across child failure retries

At the same pin, `go/service/history/workflow/retry.go:133` copies the
immediate parent, initiation ID/version and root from the prior child.
The new start carries the policy, failure, retry initiator, attempt and
backoff (`retry.go:260` and `:290`). The transfer executor still uses
the first child run ID, not the attempt current when the parent closes
(`go/service/history/transfer_queue_active_task_executor.go:2270`).

Dispatch `history-state-backfill.yml` with `cancellation=retry` for only
the before-start and held-task cases on both receivers. `true` retains
the existing cancellation controls. The source fails one or two child
attempts, waits for the retry task to be scheduled, then terminates the
parent. Only the final cancellation may establish current ownership.
Failed attempts are bypass-current writes. Both neighbor arrival orders
check the retry failure, policy, attempt increment and ancestry. A canceled
tail may bridge one missing attempt when the first run names that exact
intermediate. Attempt two must point to the first run, whereas later
attempts must not. This original comparison covers finite policies with
retryable application failures.

[Initial comparison](https://github.com/auenkr/temporal-rs/actions/runs/52847945853)
found a fixture accounting error on both receivers. A retry needs at
least two runs, so there is no singleton read. Each task state requires
exactly `2*2 + 6*3 = 22` reads, including no extra reads for replays.
[Focused run 52849093682](https://github.com/auenkr/temporal-rs/actions/runs/52849093682)
on `8738c7db9` passed 22 Rust tests and all four paired jobs. Each
receiver verified 16 delivery orders and 44 run histories, retaining
the canceled child across duplicate and stale snapshots.

## Unlimited and timed-out child attempts

At the same Go pin, `go/service/history/workflow/retry.go:96` applies
the attempt ceiling only when positive. Zero means unlimited attempts,
not unlimited time. `go/service/history/timer_queue_active_task_executor.go:699`
checks execution expiration and retry backoff before creating a retry
with a StartToClose failure through `SetupNewWorkflowForRetryOrCron`.
`go/common/retrypolicy/retry_policy.go:27` honors the exact exclusion
`TemporalTimeout:StartToClose`.

Use `cancellation=retry-extended` to batch unlimited application failures,
finite run timeouts and unlimited run timeouts. Each fixture stops after
one or two retries by terminating the parent when the final task is
scheduled or held. For held timeout attempts the source must record a
force-closed task. The parent-close request must still come from the
immediate parent, not the retry timer. A linked timeout requires an
in-progress close and a StartToClose retry in its direct successor.
The receiver checks both directions against stored neighbors. Negative
limits, exhausted retry links, listed timeout retries, unrelated
ancestors and unflushed buffers remain unsupported.

[Focused run 52850564710](https://github.com/auenkr/temporal-rs/actions/runs/52850564710)
on `46c93123d` passed 23 Rust tests and all 12 comparison jobs. Go and
Rust each covered 48 delivery orders and 132 run histories. Every case
retained the canceled child after stale and duplicate deliveries without
an extra history fetch, including tail-first `[2 0 1]`.

## Recurring cron children

At the same Go pin, the transfer executor copies the cron schedule
from the child command (`go/service/history/transfer_queue_active_task_executor.go:1985`).
`go/common/util.go:581` and `:598` set a positive initial backoff and
cron initiator even for the first run. The child does not use the
ordinary zero-backoff child start. `go/service/history/workflow/retry.go`
preserves ancestry, schedule, previous result and continued failure when
creating subsequent runs. The parent-close sender is still the immediate
parent and the first child run identifies the whole chain.

Use `cancellation=cron-child` to cover successful recurrences, a failure
on the first run, and a failure after a successful run. The source closes
the parent before or during the final scheduled task. Only the canceled
child can establish ownership. Direct neighbors must agree on ancestry,
schedule and the link. Success carries the exact completion result;
failure carries the failure and preserves the prior result. A canceled
tail can attest to one missing intermediate, not an unrelated chain.
The extended comparison below covers timeout and combined policy cases.

[Focused run 52852386572](https://github.com/auenkr/temporal-rs/actions/runs/52852386572)
on `bc2a763c8` passed 23 Rust tests and all eight paired jobs. Each
receiver verified 32 delivery orders and 88 histories, including both
two-run orders and every three-run permutation. Duplicate and stale
replays preserved current ownership and stored histories without refetch.

## Cron child timeouts and combined retry policies

At Go `6f1263af4e13f70502187053004d4680d582e043`,
`go/service/history/timer_queue_active_task_executor.go:699` checks the
execution deadline and attempts a retry before considering cron. A run
timeout supplies a StartToClose failure on the next start, not the close.
`go/service/history/workflow/retry.go:274` increments the attempt only
for a retry. Cron starts reset it to one and retain the schedule, policy,
parent, root and last successful result. A zero limit cannot exhaust.

Dispatch `history-state-backfill.yml` with `cancellation=cron-child-extended`.
The two-run finite failure and timeout fixtures close the parent during
attempt two. With three runs the same policy exhausts at two and the
parent closes after cron resets. Unlimited fixtures stop by parent close
instead. The no-policy timeout follows a success in three-run histories,
checking that the timeout does not discard the earlier result.

For a tail-first gap the first child attempt must name the missing run,
the canceled owner must be newer, and its start must agree on ancestry,
schedule, retry policy, expected attempt and prior result for a missing
retry. Ordinary non-child first attempts do not gain this exception.
Direct neighbors verify the recorded result, failure or timeout and the
retry-versus-cron initiator. Only the terminal child can become current.

[Focused run 52853968044](https://github.com/auenkr/temporal-rs/actions/runs/52853968044)
on `126191118` passed 23 Rust tests and all 18 comparison jobs. Each
receiver checked 72 orders and 198 histories across nine cases. Both
two-run orders and every three-run permutation retained the canceled
child, including duplicate and stale replay without a history refetch.

## Persisted but unflushed cancellation

Do not turn a persisted buffer into a replicated history batch. At Go
`6f1263af4e13f70502187053004d4680d582e043`, buffered events have the
placeholder ID `-123` (`go/common/constants.go:20`) and do not advance
the next event ID or version history (`go/service/history/ndc/buffer_event_flusher.go:54`).
The following are distinct boundaries:

- `replication/sync_state_retriever.go:135` returns `WorkflowNotReady`
  before checking whether transition history is enabled. The raw task
  converter skips state sync at `replication/raw_task_converter.go:775`.
- `ndc/workflow_state_replicator.go:142` rejects a non-completed execution
  even under force replication. `workflow/mutable_state_impl.go:8276`
  also refuses to generate a workflow snapshot with buffered events.
- Local NDC flushing is not permission to flush a remote buffer. It
  requires local write ownership (`ndc/workflow.go:189`). Never infer
  event IDs, batch boundaries or a terminal state from a buffered row.

Dispatch `history-state-backfill.yml` with `cancellation=buffered`.
The fixture holds task start 3, requests cancellation twice, and reloads
the database state. It checks for one buffered request with next ID 4,
probes source state sync and sends the actual running row to the target
with force both off and on. After task completion, the same request
attributes must appear at event 5, followed by the new task and a durable
cancellation at event 9. Replaying the old running row must not change
execution, owner or history rows or trigger another history fetch.

[Focused run 52855587272](https://github.com/auenkr/temporal-rs/actions/runs/52855587272)
on `fe18c89fb` passed 23 Rust tests and the Go→Go, Go→Rust and Rust→Go
comparisons. Each observed `WorkflowNotReady`, no publication before
flush and one successful fetch for the completed history despite replay.
The existing Rust source and receiver guards match Go here. No production
change or acceptance of synthetic completed snapshots with buffers is warranted.
