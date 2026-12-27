# Standalone activity failure retry across History restart

`t3/history-standalone-retry` starts at `7caa31420f0cb3637a557d7bbd448775cf3b44b2`.
Actions 52118257064 passed at `1f748b2645481f6a11f1b99517a66a127f352cbe`.
`history-standalone-retry.yml` runs `EVALS_SCENARIO=standalone_retry` with
`RESTORE_RUST_PEERS=go` or `history`, isolated PostgreSQL, Go Frontend,
Matching and Worker. Only History restarts, with the same implementation.

Pinned Go `applyFailedAttempt` advances **both** Count and Stamp when
scheduling, not at pickup. StartedStamp remains the previous attempt's
until RecordActivityTaskStarted. Both receivers reported attempt 2 while
Scheduled, the original failure, no terminal outcome and an unchanged
deadline equal to LastAttemptCompleteTime + 40s before and after restart.

- Go 161156841346: `01a2b7c7-47c0-751e-a18d-612429750ce8`, due
  13:54:20.296317419 UTC, started 13:54:20.303582606.
- Rust 161156841070: `d44f0478-0fd2-40e4-b7ed-9d75d8e1fab1`, due
  13:59:02.705700615 UTC, started 13:59:02.720212666.

Both original token replay during backoff and wrong stamp on attempt 2
returned NotFound with `activity not found for ID: <id>` and left ordered
CHASM rows unchanged. The real second failure exhausted maximum attempts,
retained the failure, rejected replay, and produced no extra token during
a five-second poll window. Empty polls are normal. A separate cancellation
timer avoids Frontend rejecting short remaining RPC deadlines.

Rust persists LastAttempt, a stamped scheduled dispatch side effect and
a CHASM pure wake task in the failure write. The shared owner-checked
timer transaction checks phase, due time and stamp, then replaces the
scheduled marker with the immediate shared dispatch. A second wake cannot
match that marker. The two focused Rust tests cover early wake, duplicate
due delivery, stale stamp, an override beyond the policy cap and equality
at the schedule-to-close deadline. Run 52115315780 captured the original
Rust `Unimplemented: standalone retry policy`.

Integration: this tree includes shared dispatch through `53e092b9b` plus
the `5786cdfd0` root-reference changes, and timer route `a46369613` plus
projection `92fc81cb`. Retain both handlers when integrating newer controls.
The retry-specific code starts at `3c57d27cc`, fixture at `97ec9737b`.
No independent Matching sender or start handler. The pair does not prove
cross-implementation restart, cross-cluster timer migration, timeout-driven
retry, crash-atomic external worker effects or unlimited retries.

## Cross-implementation restart during backoff

`t3/history-standalone-retry-swap` extends `0f502f746`. Actions 52120048067
passed all four jobs at `c05b27011008de19daf44fb54f6b89e9e1557d5b` with
the same 40-second policy and no deadline adjustment. `RESTORE_RUST_PEERS`
selects the original History and `RETRY_RESTART` its replacement. Other
services remain Go. Times below are UTC on December 27, 2026.

- Go → Rust 161162563969: `01a2b7da-b127-78bb-b71e-c34378cf3404`,
  due 14:15:32.465790061, started 14:15:32.486600890, timer 1048591.
- Rust → Go 161162563606: `1642141b-98cc-4ed8-bdb7-94be9a4b9bf4`,
  due 14:16:02.462731566, started 14:16:02.472360308, timer 1048589.
- Go → Go 161162563858 and Rust → Rust 161162563871 also passed.

Go's `chasm/tree.go` materializes a scheduled side effect as a timer of
type CHASM, not CHASM_PURE. Rust now emits that physical `activity.dispatch`
record with the same transition identity and payload as the logical task.
Rust validates the incoming stamp and phase before converting the due
marker to the shared transfer task. The older Rust pure wake reader remains.

With History stopped, the fixture requires exactly one retry dispatch
timer and inserts a second copy with visibility two seconds later. It does
not touch the original task or logical deadline. PostgreSQL `LastAttempt`
decoded as Count/Stamp/StartedStamp 2/2/1 before and after restart, then
2/2/2 after pickup and exhaustion. Exactly one attempt 2 reached the worker.
Old-token, wrong-stamp and terminal replays were rejected without CHASM
row changes. No extra delivery or row change was observed in the five-second
post-exhaustion window. The Rust tests additionally exercise duplicate due
handling before pickup. This does not prove unbounded duplicate suppression,
concurrent pollers, or cross-cluster failover.
