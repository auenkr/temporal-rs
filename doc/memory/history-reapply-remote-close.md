# Direct History reapplication of remote cancellation and termination

Base `4c4ff3482` returned Unimplemented for every eligible non-signal
in [ReapplyEvents](../../rust/crates/temporal-history/src/engine/reset/reapply.rs).
The paired regression uses the existing global namespace fixture. The
local version is 1, the remote version is 2, and the source run differs
from the target run. Select `remote_close` on the
[direct workflow](../../.github/workflows/history-direct-reapply.yml).
The existing default signal-only workflow keeps its two lanes. The
opt-in sequence shares a build and runs first on Rust History and then
on a fresh Go History owner with a new execution per owner.

## Semantics

The pinned Go reference is
[reapplyEvents](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/service/history/ndc/workflow_resetter.go#L1094)
and [the closed-workflow filter](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/service/history/api/reapplyevents/api.go).
Both close event types are ineligible to initiate a reset. When a
signal in the same batch does justify a reset, only that signal goes
to the replacement. A running target accepts cancellation once, even
if a second event uses another source event ID. Explicit termination
closes the target using the normal active close path. Terminations by
`history-service` and `history-resetter` are suppressed.

[The fixture](../../evals/cmd/evals/history_reapply_close.go) checks
the pending-task workflow's public history and the SQL current run,
next event ID, cancellation flag, status and record version at each step.

| Input | Total events | Record version relative to start |
|---|---:|---:|
| New execution | 2 | 0 |
| Local cancel and two internal terminations | 2 | 0 |
| Duplicate remote cancellation in one batch | 3 | +1 |
| Same cancellation and a distinct cancellation | 3 | +1 |
| Explicit remote termination | 4 | +2 |
| Fresh close events against the closed target | 4 | +2 |

Cancellation compares identity, cause and external initiator. Termination
compares reason, identity and details. Event links are copied in the
implementation but are not independently varied here. The earlier
Admin mixed-batch guard now uses an unsupported update admission to
exercise rejection before mutating a preceding signal.

## Other reset guards at this base

* The production shard overrides the atomic publication fallback in
  [context.rs](../../rust/crates/temporal-history/src/shard/context.rs).
  The default trait error alone does not establish a live blocker.
* [Auto-reset](../../rust/crates/temporal-history/src/engine/reset.rs)
  is called for ResetWorkflow tasks. Wrong task kind is an internal
  guard. Empty base, invalid first completion ID and an out-of-range
  point require malformed or stale state. Those cases remain guarded.
* [Repair](../../rust/crates/temporal-history/src/engine/reset/repair.rs)
  still rejects buffered or multi-node CHASM rebuilds and migration
  tasks for other archetypes. This regression does not exercise them.
* Remote updates, child, Nexus and option events on the direct route
  remain outside this change. Replication fork handling is separate.

## Evidence

[Job 162617848570](https://github.com/auenkr/temporal-rs/actions/runs/52558105894/job/162617848570)
at `9e72674b7` passed the live comparison. Rust run
`5800174e-5c30-4e39-99f6-6ceba15a541f` and pinned Go run
`01a2c28b-c203-74d7-9f2e-255eea7d70f4` each produced SQL record
versions 2, 2, 3, 3, 4, 4. Only explicit termination changed status.
All 18 calls matched expected codes, including the eight original signal
controls. The job remains red because rustfmt required a line break in
the identity filter after the comparison finished.

[Retained verification](https://github.com/auenkr/temporal-rs/actions/runs/52559725549/job/162623438018)
passed on [artifact 18160588273](https://github.com/auenkr/temporal-rs/actions/runs/52558105894/artifacts/18160588273).
It checked the digest and producer revision, rechecked the direct call count,
matched both six-row SQL sequences, confirmed identical eval sources,
and byte-compared the formatted producer Rust file with `346964bcf`.
The final source changes only formatting and the workflow trigger relative
to the producer. Take the net delta from `4c4ff3482`. The temporary
retained workflow is separate.
