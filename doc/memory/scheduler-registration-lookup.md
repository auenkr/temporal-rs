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

## Next independently shippable change

Add a read-only owner-side resolver alongside `scheduler_dispatch` under
the existing chain feature. Exercise it in shadow mode on the sender,
where the real queue task and expected request are available as an oracle.
Recover the logical task from persisted nodes independently of that queue
task. Compare with the validated transfer before releasing the lease.
Cover a valid pending start after a Go write and Rust takeover, a queued
waiter behind an active run, backoff, a stale transition, a recreated
schedule and an acknowledged start. Include a same-namespace altered target
and altered input with the original token. This isolates durable lookup
correctness without changing public start acceptance or requiring a new
RPC on pinned Go. Receiver activation still depends on the contract above.

This was a source review. No runtime behavior or feature defaults changed.
