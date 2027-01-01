# CHASM manual schedule actions

The starting point is `1295d9ed66eab4362f9135b8a3fb11cae95c3c43` and the
Go submodule remains `6f1263af4e13f70502187053004d4680d582e043`.
[53156954127](https://github.com/auenkr/temporal-rs/actions/runs/53156954127)
on `13bd909a93bc2d38101103acfd111dd3d009b590` passed both graceful
round trips with 3, 7 and 9 targets. The original
[UpdateSchedule fixture](history-seven-routes-212820d07.md) is recorded
in 52278187811/52278192097. UpdateSchedule is measured separately from
the original [22-method regression](chasm-method-evidence.md).

[53158151494](https://github.com/auenkr/temporal-rs/actions/runs/53158151494)
on `2a23982c25f4a508e00f3ea203352027c0238bc6` passed the expanded comparison
in both Go → Rust → Go and Rust → Go → Rust order. Each round trip retained
nine distinct executions for the main schedule and seven for an independent
inclusive range spanning seven hourly boundaries. Seven exceeds the default
five starts per transfer. Replaying that range after each replacement
preserved the same target IDs, run IDs, scheduler run and conflict token 2.
The test compares every target identity against the execution rows and
rejects duplicate runs. The strict 22 methods, 84 preceding handoff RPCs
and all 14 standalone retry tests passed too.

The [Go-first checkpoints](core-parity/chasm-manual/go.trace) and
[Rust-first checkpoints](core-parity/chasm-manual/rust.trace) retain the
MANUAL and BULK lines from runner output. The corresponding
[Go-first calls](core-parity/chasm-manual/go-manual.jsonl) and
[Rust-first calls](core-parity/chasm-manual/rust-manual.jsonl) contain
30 additional direct scheduler calls each. Each file has eight calls on
the initial owner, eleven after takeover and eleven on return.

## Behavior and limits

The default Rust CHASM scheduler resolves a manual override or inherits
ALLOW_ALL. Manual actions can run while paused and can precede creation.
Immediate triggers use History time. The pinned Go Backfiller subtracts
one millisecond before the first spec lookup, so a whole-hour lower endpoint
is included despite the public proto comment. The upper endpoint is included
too. The target suffix is the UTC nominal time truncated to a second.
Each range gets a distinct UUID. The durable request ID also includes a
UUID derived from namespace, schedule, conflict token and event times.

Rust materializes the bounded batch in the patch transaction, persists
the starts in the Invoker and uses the ordinary transfer and retry path.
Go creates separate Backfiller components. This comparison checks durable
outcomes after each batch settles. It does not test takeover while a Go
Backfiller is partly processed. Rust rejects batches above 1,000 actions
or the configured available buffer capacity without partially enqueueing
them. The 100-request guard is separate and matches pinned Go.

The tested policy edits apply to paused fixed-interval schedules. Manual
starts use ALLOW_ALL, including explicit overrides of SKIP. This does not
establish callback-tracked SKIP or BUFFER_ONE execution, overlap cancellation,
termination, jitter, arbitrary calendar backfills or unbounded continuation.
Production feature defaults, the classic scheduler and Nexus are unchanged.

## Reproduction

Run [CHASM method evidence](../../.github/workflows/chasm-methods.yml) on a
ref containing these changes after the workflow is registered for manual
dispatch. The [manual scenario](../../evals/core-parity/chasm_manual.go.inc)
uses a unique task queue per schedule with no target poller. It runs in the
same disposable databases and sequential History processes as the
[handoff cases](../../evals/core-parity/chasm_cross.go.inc).
The [trace check](../../evals/core-parity/check_manual.py) binds scheduler
RPCs to those owner PIDs and requires the two exact rejection messages.

| Phase | Main schedule | Required committed state |
|---|---|---|
| Seed | Create an hourly schedule. Combine pause, immediate trigger and two inclusive backfill times. Replay the patch, then edit ALLOW_ALL to SKIP. | Three actions, conflict token 2 then 3. |
| Takeover | Replay the patch and edit. Reject a new edit with a stale token. Trigger with explicit ALLOW_ALL and backfill three times across two ranges plus an empty interval. Replay and change SKIP to BUFFER_ONE. | Seven actions, conflict token 4 then 5. |
| Return | Replay the previous writes and restore ALLOW_ALL. Reject unpause combined with 101 ranges, then backfill two more hours twice with the same request ID. | Still paused. Token 6 survives rejection. Final token 7 and nine actions. |

[Inventory run 53159125155](https://github.com/auenkr/temporal-rs/actions/runs/53159125155)
on `0970b6d36bcab9b66da0552ae38cb67545203f4f` reproduced the 342-row RPC
table and 44 original owner-method status sets. It verified all three trace
sets, including the phase-by-phase action counts, tokens and stable run IDs.
Both workflows are manual after verification.

## Follow-up

[Tracked recovery](chasm-tracked-recovery.md) supersedes the bounded range
and ALLOW_ALL-only execution limits above for paused fixed intervals.
The original manual checkpoints remain mandatory.
