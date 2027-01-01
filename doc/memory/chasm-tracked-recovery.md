# CHASM manual overlap and range recovery

[Actions 53161300759](https://github.com/auenkr/temporal-rs/actions/runs/53161300759)
passed on `02e536d0bf3068e74defb55c988ea8f3df59fc92` based on
`af94f5dc03ecd48cd3bb8249a259527aa6036647` with pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. The default Rust build and
Go History took turns in both orders on separate disposable databases.
Each replacement checked the previous PID had exited. Go Frontend, Matching
and Worker stayed in place. Each target queue had a unique name and only
the scenario polled it, one task at a time.

| Paused hourly backfill | Started | Skipped | Deferred after first start |
| --- | ---: | ---: | ---: |
| SKIP, 3 matches | 1 | 2 | 0 |
| BUFFER_ONE, 3 matches | 2 | 1 | 1 |
| BUFFER_ALL, 3 matches | 3 | 0 | 2 |
| SKIP, 1,001 matches | 1 | 1,000 | 0 |

The [scenario](../../evals/core-parity/chasm_tracked.go.inc) replays the
same patch in each phase. It compares all execution rows for each prefix,
including old runs, with the expected UTC workflow IDs and stable run IDs.
It checks the scheduler run, token 2, pending request IDs, callback flag,
FIFO order, completion timestamps, Describe projections and inherited
result in the next workflow's start event. Each real completion is followed
by a duplicate carrying a different result. The persisted Invoker and
LastCompletionResult must remain protobuf-equal. The first replacement
finishes the leaders. The returning owner drains the remaining actions.

The [Go-first](core-parity/chasm-tracked/go.trace) and
[Rust-first](core-parity/chasm-tracked/rust.trace) checkpoints include the
first oversized cursor at match 450, attempt 1, stamp 2. The replacement
must reach the exact final count and remove the cursor. Go reserves 50
slots after halving the default 1,000-entry buffer and subtracting pending
entries above ten retained actions. Divide the remainder across active
ranges. Subtract one millisecond from the first lower bound only. Resume
strictly after the persisted match with the original range UUID. A capacity
stall rearms the stamped timer without advancing the cursor.

[Trace verification](../../evals/core-parity/check_tracked.py) binds 42
additional calls per order to the same peer and History PIDs as the original
handoffs. The 22-method status sets, seven same-owner recovery checks per
language, 84 original handoff calls, 60 manual calls, nine and seven target
ALLOW_ALL cases and 14 Rust standalone retry tests passed.

## Implementation and limits

[53159930725](https://github.com/auenkr/temporal-rs/actions/runs/53159930725)
showed both owners could seed the three queues. Matching then reported
`unsupported callback tree or task` when Rust loaded Go targets. Reload
now requires a stored workflow start request for manual IDs, the exact
callback key and validated namespace, scheduler run, root and request token.
Go Frontend moves last completion and continued failure to the outer History
request. The Rust issuer matches that normalized envelope once and scopes
admission to target creation. Dropping the RPC guard removes the permit.
[53160837091](https://github.com/auenkr/temporal-rs/actions/runs/53160837091)
caught a borrow conflict resolved by reading the component map through
the immutable context.

The issuer and receiver must share a History process for new Rust tracked
registrations. Cross-host routing, crashes during dispatch, timeout-derived
expiration fields, automatic tracked schedules, cancel/terminate policies,
retry chains, failure payloads and concurrent edits during range processing
remain outside this evidence. The oversized case bounds work via SKIP.
It does not exercise a full buffer of pending targets, legacy zero-stamp
timers or custom retry intervals. Run the manual
[CHASM workflow](../../.github/workflows/chasm-methods.yml) for live evidence
and the [inventory workflow](../../.github/workflows/core-parity-inventory.yml)
to recheck the archived calls.

[Inventory 53163186113](https://github.com/auenkr/temporal-rs/actions/runs/53163186113)
passed on `1db930c5b131461e4e72631f89b39797b1a81206`, reproducing the
342 RPC rows and both archives' 44 owner-method status sets. Both workflows
returned to manual dispatch after verification.

[Automatic intervals and routed registration](chasm-routed-intervals.md)
supersedes the process-local admission design above. The new comparison
uses a separate Go sender and a single live History owner per phase.
