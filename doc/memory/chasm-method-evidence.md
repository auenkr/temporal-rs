# Direct CHASM method evidence

The original follow-up covers the 22 rows without a prior citation in the
[core service audit](core-parity.md). The original production baseline was
`52050a59d6000f02494306739e541dd0c78eb695` and the Go submodule is
`6f1263af4e13f70502187053004d4680d582e043`.

## Manual scheduler follow-up

[53158151494](chasm-manual-actions.md) reran the strict 22 methods and
the existing handoffs with a separate four-method scheduler comparison.
It exercised immediate triggers, bounded inclusive backfills and overlap
policy edits on paused schedules. Each handoff order preserved nine main
targets and seven independent backfill targets. The exact scope and limits
are in the [manual action report](chasm-manual-actions.md).

## Sequential History ownership changes

[Run 53153256181](https://github.com/auenkr/temporal-rs/actions/runs/53153256181)
on `32dc6231de8d0abde74d81bee3ab771ed550f1ee` passed both Go → Rust → Go
and Rust → Go → Rust. The [handoff cases](../../evals/core-parity/chasm_cross.go.inc)
follow the original 22-method comparison and same-language restart in each
database. Each swap stops History, waits for membership removal, starts the
new owner and reconnects. The client verifies the old PID is gone and checks
the new executable and peer. The [trace check](../../evals/core-parity/check_cross.py)
requires three different PIDs, the expected owners in order and exact call
counts by phase. Only nine CHASM methods participate directly in these
additional checks. The Go Frontend handles worker poll, heartbeat and
completion calls on private queues.

[Run 53154498908](https://github.com/auenkr/temporal-rs/actions/runs/53154498908)
at `09569511eb3b64b93e8d5c1d02e5af385aa70166` passed the expanded comparison,
all 22 strict method checks, seven same-language recovery checks per owner
and 14 Rust retry tests. The running edit requested a 120-second heartbeat
with a 100-second start-to-close timeout. Both owners returned and persisted
100 seconds for each. A distinct request with a negative heartbeat returned
InvalidArgument and exactly `invalid HeartbeatTimeout: negative duration`.
Both the saved options and original request ID survived this error.

The [Go-first trace](core-parity/chasm-handoff/go-cross.jsonl) and
[Rust-first trace](core-parity/chasm-handoff/rust-cross.jsonl) each record
16 initial calls, 19 takeover calls and seven return calls. The separate
[status ledger](core-parity/chasm-handoff/methods.tsv) covers the original
22 methods on each owner. The inventory workflow checks both trace sets.
[Inventory run 53156367247](https://github.com/auenkr/temporal-rs/actions/runs/53156367247)
on `011cd1a5663d39ab622cec1380db51e5271b8dab` reproduced the 342-row ledger
and 44 owner-method status sets and verified both ordered 42-call traces.

| Case | Before handoff | Second owner and return |
|---|---|---|
| Delayed first dispatch | Schedule attempt one with a 20-second delay | Require the same future delivery time while still pending, poll no earlier than that time, complete and read the same completed run on return. |
| First-dispatch pause | Pause an unpolled activity, then change heartbeat and start-to-close to 80 and 100 seconds | Check both durations, replay pause and the edit, unpause, poll and complete. The returning owner sees completed attempt one. |
| Running edit | Eager attempt with a 10-second heartbeat and 60-second start-to-close. Change both timers. | Read saved options, replay the same request ID with a one-second heartbeat and require the saved response. After the delayed control has fired, heartbeat and complete with the original token. Check completion on return. |
| Schedule patch | Pause an hourly ALLOW_ALL schedule and save its SQL run, update time and conflict token 2 | Replay pause, unpause twice with one ID, then apply a combined pause and unpause. Require tokens 2, 3 and 4 and final unpause notes. Replay on return with unchanged update time and token. |
| Schedule deletion | Create and delete an independent schedule | Require the same closed SQL run and FailedPrecondition with `schedule closed` in all three phases. |

This covers graceful single-owner replacement on loopback PostgreSQL.
Crash recovery, concurrent ownership, arbitrary schedule triggers, backfills,
option restoration and policy edits are outside these cases. No default
feature, public Frontend, Nexus, classic scheduler or child workflow changed.

## Strict parity after the first five fixes

[53150187400](https://github.com/auenkr/temporal-rs/actions/runs/53150187400)
on `281eb73cf39b3fe5a59ac47116d789bb0d5667a7` passed all **22 direct
successes**, including the prior 17 controls. There were no rejection-only,
blocked or divergent methods in this fixture. Each owner passed seven recovery
checks. The 13 existing standalone retry tests passed. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53150187400/artifacts/18405554262)
supplied the [Go trace](core-parity/chasm-fixed/go.jsonl),
[Rust trace](core-parity/chasm-fixed/rust.jsonl) and [status sets](core-parity/chasm-fixed/methods.tsv).
The current comparator requires OK for every method and identical expected
error sets for both owners. The previous traces remain under `core-parity/chasm`.

| Former difference | Checks now required from both owners |
|---|---|
| StartActivityExecution | One-hour delay, execution time, next delivery and no retry interval across restart. A second three-second delay reaches a real queue poll no earlier than requested and completes. |
| PauseActivityExecution | Pause the unpolled first dispatch, observe paused attempt one and no next delivery before and after restart. Preserve retry pause coverage. |
| UpdateActivityExecutionOptions | Change the queue and then set a 20-second heartbeat timeout on a paused retry. Verify the returned timeout and persisted value after reset and restart. |
| PatchSchedule | Replay the same pause request. Verify notes, paused state, update time and conflict token 2 in SQL, including after restart. |
| DescribeSchedule | Read an independent active schedule, delete it, then require FailedPrecondition and exactly `schedule closed`. |

That revision supported isolated pause. Immediate triggers retain the
existing feature guard. That earlier comparison did not cover arbitrary patches,
running-attempt option edits, or mixed-owner recovery. The runtime changes
are limited to the CHASM scheduler and standalone activity paths. The public
Frontend and classic scheduler are unchanged.

[Inventory and timer run 53151700502](https://github.com/auenkr/temporal-rs/actions/runs/53151700502)
on `5271fb159` verified the 342 cited RPC rows and 44 owner-method status
sets byte for byte after runner formatting. The added standalone retry test
passed for resume at 30 and 90 seconds around a 60-second delay. It checks
old-stamp rejection, timer versus immediate delivery and the pickup deadline
five seconds after the later of resume and original delivery. The manual
CHASM workflow includes this test in its standalone retry filter.

## Original results before fixes

[Run 53149038829](https://github.com/auenkr/temporal-rs/actions/runs/53149038829)
at `94e86f37adc1b90de5f58c2c7f9503067c9a276a` passed the differential gate.
Both owners passed all five recovery checks. Of 22 methods, 17 had direct
success without an observed difference, five had a confirmed divergence,
zero had rejection-only evidence and zero were blocked. Divergence takes
precedence when the same method also succeeded on a narrower input.
Only PatchSchedule lacked a Rust success. A green gate requires these known
differences to reproduce. Review and update expectations when fixing them.

The [ledger](core-parity/rpc.tsv) retains the original classification for each method.
[Go trace](core-parity/chasm/go.jsonl), [Rust trace](core-parity/chasm/rust.jsonl)
and [status sets](core-parity/chasm/methods.tsv) are copied from the
[artifact](https://github.com/auenkr/temporal-rs/actions/runs/53149038829/artifacts/18405457199)
with digest `sha256:1fd0f9b571b219829dd90eef38cb2fa6da85662a99bda1dced962c12d490b9c7`.

| Service | Direct successes without observed differences | State and error controls |
|---|---|---|
| ActivityService | DescribeActivityExecution, ResetActivityExecution, UnpauseActivityExecution, RequestCancelActivityExecution, PollActivityExecution, DeleteActivityExecution | Fail an eager task into a one-minute retry. Pause attempt two, change its queue, reset to attempt one with KeepPaused. Verify pause across restart, unpause, cancel, check failure outcome and canceled status, delete and require NotFound. |
| ConcurrencyService | Batch, Wait | Missing release returns NotFound. Reserve the only slot, commit alongside a missing slot, wait for zero tokens, replay commit after restart, release twice and require one wake token. |
| NexusOperationService | StartNexusOperation, PollNexusOperation, RequestCancelNexusOperation, DescribeNexusOperation | Replay start, reject conflict, poll for the async token, replay and conflict cancellation, verify acknowledged cancellation and running operation across restart. Reject malformed long poll token. |
| SchedulerService | CreateSchedule, DeleteSchedule, CreateSentinel, CreateFromMigrationState, MigrateToWorkflow | Duplicate create, hidden sentinel and reservation collisions. Verify paused SQL root with token 37, closed migration source and stable legacy owner after restart. Closed migration replay returns FailedPrecondition. |

## Reproduction

For the original divergence gate use revision `3a963264f`. For strict parity run [CHASM method evidence](../../.github/workflows/chasm-methods.yml)
on the tested branch in GitHub Actions. Manual dispatch requires the workflow
to be registered on the default branch. The runner adds the
[scenario](../../evals/core-parity/chasm.go.inc) to the eval harness and
selects only that scenario. Both server binaries use their normal builds.
Go Frontend, Matching and Worker stay fixed. The only dynamic override is
[signal with start from workflow](../../evals/config/nexus-direct.yaml).

Each History owner gets separate disposable PostgreSQL default and visibility
databases. The client calls History on 127.0.0.1 port 7234 with retries disabled,
checks the peer and History executable, then reconnects after a graceful
same-language History restart with a new PID. All IDs and queues are synthetic.
The Nexus worker uses a task queue endpoint. The separate handoff phase
then replaces History twice. The direct RPC checks do not establish public
Frontend parity, crash recovery, external endpoint behavior or other stores.

The `chasm-methods` artifact contains per-owner JSONL traces (method, peer,
phase, PID, status and message), scenario output, service logs and the
[comparator](../../evals/core-parity/check_chasm.py) summary `methods.tsv`.
The workflow requires both scenario exits and the exact per-method status
sets. A status match alone cannot establish the state checks. The additional
HistoryService.CancelNexusOperation negative controls inside the Nexus fixture
are outside the 22-method denominator.

## Controls and diagnostic history

[53147363149](https://github.com/auenkr/temporal-rs/actions/runs/53147363149)
on `3e8a3eef2` failed. A one-hour start delay blocked the rest of the Rust
activity chain. The first delete followed a pause that succeeded only on Go,
so its different Describe errors were insufficient to isolate that difference.
[53148359836](https://github.com/auenkr/temporal-rs/actions/runs/53148359836)
on `e75cf9bee` repeated deletion on independent active schedules and confirmed
the difference. Its Go scenario passed. Rust stopped the activity family on
first-dispatch pause. These exploratory runs are not green comparisons.

## Reproducers for runtime owners

Use fresh UUIDs for business and request IDs. The method names below refer
to History-hosted CHASM services. All requests include the actual namespace
ID and the corresponding public request where applicable.

| Method | Controlled input | Pinned Go | Default Rust |
|---|---|---|---|
| ActivityService.StartActivityExecution | Type probe, private queue, one attempt, 1 minute start-to-close, 2 hours schedule-to-close, no callbacks or links, 1 hour start delay | OK with started flag and run ID | Unimplemented, `standalone activity requires immediate dispatch without callbacks or links` |
| ActivityService.PauseActivityExecution | Start with no delay on a fresh unpolled queue, replay the start request, pause that exact run before retry | OK | Unimplemented, `pause outside standalone retry` |
| ActivityService.UpdateActivityExecutionOptions | On a paused retry after a successful task_queue.name change, set heartbeat_timeout to 20 seconds | OK with updated timeout | Unimplemented, `standalone timer or policy update` |
| SchedulerService.PatchSchedule | Create an active hourly ALLOW_ALL start-workflow schedule, then send `Pause="audit pause"` | OK, paused with those notes in SQL, still paused after restart | Unimplemented, `Not yet implemented`, still active in Describe and SQL across restart |
| SchedulerService.DescribeSchedule | After restart create a separate active schedule, check the target and unpaused state, Delete successfully and immediately Describe the same ID | FailedPrecondition, `schedule closed` | NotFound, `scheduler not found for ID: <id>` |

Inspect Rust History `src/engine/standalone.rs` for start restrictions,
`src/workflow/mutable_state/standalone.rs` for retry-only pause and
`src/engine/scheduler.rs` for closed schedule lookup. The original static dispatch
entry for PatchSchedule was behind `eval-scheduler-chain` in
`src/handler/scheduler.rs`. The default-build response is the relevant
result here. The fixture does not enable that feature.

[Inventory run 53149595627](https://github.com/auenkr/temporal-rs/actions/runs/53149595627)
on `3be71e348` verified the citations and reproduced the updated 342-row
RPC table and the 44 owner-method status sets byte for byte from the
checked-in evidence. Both workflows are manual after verification.

[53161300759](https://github.com/auenkr/temporal-rs/actions/runs/53161300759)
rechecked all 22 methods with [tracked manual actions and range recovery](chasm-tracked-recovery.md).
The additional CreateSchedule, PatchSchedule and DescribeSchedule calls
exercise existing methods and leave the method count unchanged.

[53167665960](https://github.com/auenkr/temporal-rs/actions/runs/53167665960)
added [automatic fixed intervals and routed registration](chasm-routed-intervals.md)
to the 22-method run. Both orders passed 24 additional interval calls each.
