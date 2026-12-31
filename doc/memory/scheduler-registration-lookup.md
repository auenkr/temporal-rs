# Can History verify a scheduler callback from durable state?

Assessment at `372832680` (main `68ab2e943` plus integration evidence).
Keep new registrations behind `eval-scheduler-start`. The durable state
contains useful evidence, but the receiving History engine has no operation
to obtain an authoritative dispatch decision from the scheduler owner.

## Where the evidence lives

Paths below are relative to `rust/crates/temporal-history/src`.

* `workflow/mutable_state/callbacks.rs::scheduler_token` checks the namespace,
  scheduler root, nonempty run and request ID. These identify a lookup key.
  The caller can supply all of them, including the public identity and target.
  The root reference does not identify the Invoker task transition or offset.
* `engine/start.rs::start_workflow_execution` runs on the target workflow
  shard. `engine/delete.rs::any_run` uses that engine's cache and the supplied
  shard. Changing its key to a scheduler ID does not route to the scheduler
  owner. The two IDs can map to different shards even in one namespace.
  `handler/scheduler.rs::scheduler_reservation` routes by schedule ID, but
  DescribeSchedule accepts no exact run or pending dispatch to validate.
  A read of the current schedule could select a replacement after deletion.
* On the owner, `workflow/mutable_state/scheduler.rs::scheduler_invoker_state`
  decodes only the Invoker data blob. A matching buffered request can be
  waiting, backing off or already started. The sender's `scheduler_dispatch`
  also checks the task category, path, destination and logical task.
  `temporal-chasm/src/live/tasks.rs::check_side_effect_task` compares the
  component's initial transition and matches the task transition and offset
  in the node's side-effect tasks. The owner can then reconstruct the
  eligible start using `temporal-chasm/src/scheduler/outbound.rs::request`
  for the supported tracked shapes.

## Required contract

Route a server-internal lookup to the active scheduler owner before taking
the target pointer lease. Verify the exact current scheduler run and recover
the dispatch from persisted Invoker task metadata. Require one eligible
start and compare its complete effective request after the same Frontend
and History normalization, including input, workflow type, queue, conflict
and reuse policies, target, request ID and sole callback. A matching ID
alone could authorize different workflow input. Treat ownership loss as
retryable and unsupported owners as unavailable for this path. A local-only
shortcut would make acceptance depend on shard placement and break mixed
Go/Rust ownership.

Define when authorization becomes durable. A point-in-time read can race
a pause, deletion or takeover before target creation. One option is an
owner-persisted dispatch decision bound to the exact request and generation
that survives retries until the target outcome is reconciled. The sender's
post-RPC ownership check in `engine/scheduler.rs::dispatch_tracked_start`
protects acknowledgment only. It cannot undo a target already created.

Handle duplicate delivery separately. `engine/start.rs` constructs a new
run before the create conflict exposes `current.request_ids`. A blanket
pending-task check there would reject a valid replay after acknowledgment.
For an existing matching start, verify the original target registration and
return its existing run without creating or attaching anything. An options
update request ID cannot establish that start. Preserve the existing
[replay control](schedule-selected-handover.md#receiver-provenance-and-registration-replay).

## Owner-side shadow comparison

At `aa06b5dba`, `resolve_scheduler_transfer` reads the loaded run's Invoker
node under `eval-scheduler-chain`. It requires a single logical execute
transfer, reconstructs the CHASM task without queue input, and reuses
the sender's validation and request builder. It checks for a unique
pending attempt due at the Invoker watermark. Before lease release, the
sender compares the owner, task identity and complete request with the
queue path. A mismatch affects the eval result only. The receiver gate,
production defaults and outbound fixture path are unchanged.

[Feature Clippy 52951074242](https://github.com/auenkr/temporal-rs/actions/runs/52951074242)
passed with warnings denied and no formatter diff after removing a
redundant trigger struct default found by the first check.
[Focused Evals 52951091886](https://github.com/auenkr/temporal-rs/actions/runs/52951091886)
passed `scheduler_timer_queued` on PostgreSQL, one iteration. Both mixed
handover sequences matched the Go baseline's FIFO, budget and start counts.
The artifact's `scheduler-shadow.txt` and History logs showed:

* After Go→Rust takeover, three timer observations found no eligible
  transfer while the Go-written waiter was blocked. After release,
  `06-history-rust.log` matched `sched-auto-f42e8ad9-8581-5e0b-a5af-93e79a851f62`
  to Frontend run `f8a4d128-3c1b-4929-917d-3dab43463204`.
* Before Rust→Go takeover, `07-history-rust.log` matched leader
  `sched-auto-ef52c7b1-4ed2-5883-b261-b49d469af843` to Frontend run
  `07d609dd-c4d9-44cb-86db-4503ea9ba3d7`. Each request retired exactly
  once in updated mutable state after acknowledgment, before persistence.

The negative controls use copies. They advance backoff beyond the watermark,
substitute another owner run ID, change the task transition, and alter
target or input while keeping the callback. No forged RPC is sent.
This does not exercise a real deletion/recreation race or a fresh database
read after acknowledgment. The released waiter's transfer was generated
under Rust ownership. A follow-up should hold a Go-generated physical
transfer before dispatch and let Rust validate it after takeover.
Receiver activation still depends on the cross-owner contract above.
