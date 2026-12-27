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
