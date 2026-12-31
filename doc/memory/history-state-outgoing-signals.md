# Closed sender snapshots with outgoing signals

Use `history-state-backfill.yml` with `cancellation=signal-outgoing`.
This is a Go History source with Go and Rust receivers. It is distinct
from `signal-pending`, which tests **incoming** request IDs on the target.

## Durable evidence

The fixture observes inserts into `signal_info_maps` in the disposable
Actions PostgreSQL database. This records the committed protobuf even
when the transfer finishes before a second RPC could observe it. It does
not change the queue, command, history or mutable-state rows. Two real
Go senders signal the same running destination:

- The normal sender initiates at 5 in batch 4. Match the original
  `SignalInfo.request_id` to the destination's event, then check that
  acknowledgment 6 references 5 and the sender's pending map is empty.
- The other sender issues signal and complete in one workflow task.
  Close 6 is **not** an acknowledgment. Compare its persisted map with
  the original insert and verify only the normal sender reached the
  destination. Replay the closed snapshot twice, checking ownership,
  history reads and the destination separately.

## Why the Rust guard matters

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` creates the UUID in
`api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1444`.
`workflow/mutable_state_impl.go:5744` stores it in `SignalInfo`, not in
the initiation history event. `transfer_queue_active_task_executor.go:741`
stops a closed sender before delivery. `workflow/task_refresher.go:587`
skips outgoing signal generation for completed runs. Missing-run snapshot
recovery loads sanitized state (`ndc/workflow_state_replicator.go:1846`).
These paths are relative to `go/service/history`.

Rust `workflow/mutable_state/rebuild.rs:179` generates a fresh request ID
and a signal task during ordinary event replay. Applying the full snapshot
afterward is insufficient: `workflow/pending.rs:230` skips replacement
when both update transitions are absent. The focused fixture disables
transition history. Accepting that event layout by itself could therefore
persist a different UUID and generate work Go would not recreate.

Do not infer an acknowledgment or a right to resend from a retained row.

## Original guard result

[Run 52868963870](https://github.com/auenkr/temporal-rs/actions/runs/52868963870)
on `c5a569005` passed 24 Rust tests and both comparison jobs. Go restored
the original pending protobuf and replayed without a second fetch. Rust
returned `Unimplemented: unsupported remote snapshot close` twice before
any remote read or execution, owner or history write. The destination
remained absent on standby; only the acknowledged signal appeared on the
active destination. This is a verified rejection, not recovery parity.

## Guarded snapshot recovery

Only a completed, first-attempt, standalone root with the observed
six-event layout qualifies. Require a single `SignalInfo` keyed by 5,
count one, batch 4, matching version, no update transition, and a non-nil
request UUID. Check the actual completion, initiation and close in the
same batch, including the two references to task completion 4. The target
must have a distinct workflow and run, explicit run UUID, same namespace
and no child-only constraint. Reject chains, forks, retries, cron, mixed
incoming signals and other pending work.

The snapshot replay path applies the initiation with the durable UUID
and skips transfer generation. Ordinary history replay is unchanged.
History cannot independently authenticate a well-formed UUID on first
delivery because the initiation event omits it. The source snapshot is
authoritative for that field. On equal-version replay compare the pending
record to local state and reject a substituted UUID without refetching.

The focused eval observes standby `transfer_tasks` inserts, including tasks
that could be consumed before a later query. It also checks the source
destination history, absence of a standby destination, exact persisted
protobuf, branch and owner, and one successful fetch across deliveries.

[Focused run 52871980249](https://github.com/auenkr/temporal-rs/actions/runs/52871980249)
on `466d7cd6b` passed 25 Rust tests and both Go→Go and Go→Rust jobs.
Neither receiver inserted a signal transfer for the recovered sender or
caused another delivery. Rust rejected eight malformed snapshots before
fetch or publication (missing row, empty or nil UUID, wrong batch, event,
version, extra row or incorrect count) and rejected a changed UUID on
replay. Event 3 is a task start here, unlike the six-event cancellation
layout; do not classify the event from history length alone.

## Rust-originated outgoing signals

`cancellation=signal-outgoing-rust` runs `signal-outgoing` only with
`sender` (Rust→Go) and `sender-rust` (Rust→Rust). [Focused run 52873372440](https://github.com/auenkr/temporal-rs/actions/runs/52873372440)
at `ac092f71a` passed both pairs and 25 Rust tests. The acknowledged
control delivered the committed UUID and removed its pending row. The
closed sender retained a distinct non-nil UUID. Both receivers preserved
the original SignalInfo across two deliveries with one history fetch.
Neither queued a standby signal transfer or created the destination;
the full active destination history remained identical with one signal.
Rust also rejected eight malformed snapshots and a substituted replay
UUID. No production change or broader recovery support was needed.

## Mixed acknowledged and pending signals

`cancellation=signal-mixed` uses one pinned Go sender. The first task
completes at 4 and initiates 5. Ack 6 matches the initiation's namespace,
target and event ID, and schedules task 7. After start 8, completion 9
initiates 10 and 11 and closes at 12. The cumulative count is **three**,
but only 10 and 11 belong in the pending map. The committed insert for 5
matches the sole destination signal; its UUID cannot be recovered from
the sender history. Count and cache 5 without creating a transfer or a
temporary pending row, then consume 6 without deleting a missing row.
Use the exact pending UUIDs keyed by event ID, not map iteration order.

[Focused run 52875740058](https://github.com/auenkr/temporal-rs/actions/runs/52875740058)
at `9e65afb6e` passed 25 Rust tests and Go→Go and Go→Rust. Both receivers
preserved history, ownership, count and both original pending records over
two deliveries with one fetch. Neither queued a standby signal transfer
or changed destination history. Rust rejected missing, duplicate UUID,
resurrected ack, wrong batch and wrong count evidence before fetching,
then rejected both a changed UUID and swapped UUIDs on replay. The new
layout is restricted to this closed standalone sequence; arbitrary signal
interleavings and open senders are not covered. Initial UUID provenance
still depends on the source snapshot, not initiation history.

## Missing-target failure between acknowledgment and close

`cancellation=signal-failed` uses a real absent run in the same namespace.
Go `MutableStateImpl.AddSignalExternalWorkflowExecutionFailedEvent` passes
`common.EmptyEventID` as the completion ID. Rust does the same: failure 11
references initiation 10, **not** completion 9. Validate the zero completion
ID, not-found cause, namespace, target and control against the initiation.
The earlier ack 6 resolves 5. Neither resolved row belongs in pending state.
Task completion 14 initiates 15 and 16 before close 17. Count all four
signals, but restore only the two pending UUIDs. This does not enable other
failure causes, arbitrary result orders or running sender recovery.

[Focused run 52877153471](https://github.com/auenkr/temporal-rs/actions/runs/52877153471)
at `9627d4758` passed 25 Rust tests and all four Go/Rust sender/receiver
pairs. Each observed four distinct committed IDs, preserved both pending
records and exact history across duplicate delivery, and left the successful
destination at one signal. No standby signal transfer or destination appeared.
Each Rust receiver rejected six malformed snapshots including a resurrected
failed row, plus changed and swapped pending IDs on replay.

## Continue-As-New with pending outgoing signals

`cancellation=signal-continued` sends one signal in the same task as each
Continue-As-New or terminal completion. Every run has initiation 5 in
batch 4 and closes at 6. Both senders retain a **different** committed
SignalInfo UUID per run, even for identical initiation IDs and targets.
Do not move a predecessor's row to its successor. Go's task refresher
skips signal generation for both closed statuses. Rust checks the close's
completion and successor IDs and requires workflow-initiated successors.
The new chain path excludes mixed outcomes, children, retry and cron.

[Focused run 52878412750](https://github.com/auenkr/temporal-rs/actions/runs/52878412750)
at `9d8cddeaf` passed 25 Rust tests and all four Go/Rust pairs. Each pair
checked 22 run-specific IDs across both two-run orders and all six three-run
orders. Predecessors never took current ownership; the terminal run retained
it through duplicate and stale replay. Each history was fetched once, the
standby inserted no signal transfer, and the active destination's two-event
history remained unchanged. No standby destination was created.

## Finite workflow retries with pending outgoing signals

`cancellation=signal-retry` uses retryable application failures followed
by successful completion. Each attempt initiates a signal at 5 and closes
at 6. A failed predecessor must have retry state InProgress and a matching
successor ID. Check the retry policy, attempt, positive successor backoff,
and continued application failure; when the adjacent run is present, check
the failure and policy across the link. The pending UUID belongs only to
the originating attempt. This path does not cover unlimited policies,
terminal retry exhaustion, timeouts, child runs or cron.

[Focused run 52879749144](https://github.com/auenkr/temporal-rs/actions/runs/52879749144)
at `ad50988b7` passed 25 Rust tests and all four Go/Rust combinations.
Each pair verified 22 distinct committed IDs in both two-attempt orders
and all six three-attempt orders. Duplicate and stale deliveries left the
successful run current, histories intact and the destination unchanged.
No standby signal transfer or destination was created.

## Unlimited retries and run timeouts

`cancellation=signal-extended` batches two cases across all four Go/Rust
pairs. `signal-unlimited` uses maximum attempts zero but completes after
two or three attempts. `signal-timeout` covers a standalone run without a
policy and both orders of a two-attempt run timeout ending in exhaustion.
The signal is initiated at 5 in completion batch 4; the timer closes at 6
in a separate batch. Require the run deadline, matching retry state and
successor, and a start-to-close timeout failure on the retry start.

In the isolated timeout fixture only, an active PostgreSQL trigger moves
transfers matching the destination run UUID to `held_signals` before queue
consumption. Decode and require exactly one signal task for initiation 5
per sender. This preserves real timer history and original SignalInfo rows
without racing active delivery. It tests closed snapshot recovery, not
resumption of the held active queue or the already-delivered race.

[Focused run 52881249286](https://github.com/auenkr/temporal-rs/actions/runs/52881249286)
at `d190148b7` passed 25 Rust tests and all eight paired jobs. Each peer
combination preserved 22 original unlimited-retry UUIDs and five timeout
UUIDs, with correct ownership after duplicate and stale replay. No standby
signal transfer, standby destination or active destination change occurred.

## Recurring cron senders

`cancellation=signal-cron` exercises success → application failure → worker
cancellation and success → run timeout → worker cancellation. Every run
initiates at 5 and closes at 6. Only the timeout case holds active transfers
as described above. The next cron start keeps the last successful result and
the intervening failure. Require the matching schedule, links, cron initiator,
attempt one and positive backoff. Child runs and combined retry policies are
not enabled for this outgoing layout.

[Initial comparison](https://github.com/auenkr/temporal-rs/actions/runs/52882371703)
passed both Go receiver cases but Rust treated event 3 of a six-event
canceled tail as a cancellation request. Check the event type: with an
outgoing signal, event 3 starts the task and 4 completes it. The worker
can cancel at 6 without a separate cancellation request.

[Focused run 52883337476](https://github.com/auenkr/temporal-rs/actions/runs/52883337476)
at `d994c00fd` passed 26 Rust tests and eight paired jobs. All four Go/Rust
combinations verified all six delivery orders for each chain, 18 original
UUIDs per case, exact history and terminal ownership through duplicate and
stale replay. No standby signal task or destination appeared and the active
destination history remained unchanged.
