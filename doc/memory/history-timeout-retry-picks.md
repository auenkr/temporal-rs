# Timeout retry M2 handoff — pending verification

No integration yet. Pinned Go: `6f1263af4e13f70502187053004d4680d582e043`.

## Minimal order

1. Require the standalone retry stack through `1f748b264` and M7's
   `c05b27011` scheduled CHASM dispatch (four failure-driven swaps passed
   in `52120048067`). Skip already integrated equivalents. Do not apply
   `8c9b1e622` on top: it imports that same dispatch implementation.
2. Production and focused tests: `0c855f3e` after M7. In `standalone/retry.rs`
   retain only the removal of start/heartbeat logical timers before M7's
   `persist_standalone_dispatch(attempt.stamp, true, due)`. Keep M7's timer
   category, background route, engine checks and legacy pure reader. Keep
   retry pickup timer arming inside `!duplicate` in `standalone/dispatch.rs`.
   The exact resolved Rust delta is `git diff c05b27011 8c9b1e622 -- rust`
   (five files); prefer that delta over replaying the conflict.
3. Evals: `d49d47d3b` then `a230512f9`. Omit verification trigger commit
   `3314454c3`; remove the baseline caller's branch push trigger for M2.
   Preserve both timeout inputs and exact gates, plus M7's original
   `standalone_retry` selector, restart variable, swap branch and Rust build
   for either Rust owner. Keep four failure jobs, but only two initial-owner
   jobs per timeout caller: omit the extra restart dimension for timeout
   modes (or give it one neutral value). Both takeover jobs build Rust.
   Do not replace M7's `activity_standalone_retry.go` or duplicate its timer.
4. Notes `a3b8b5e2` and the takeover note in `a230512f9` need final evidence
   before handoff. These instructions are provisional, not verified picks.

## Evidence required

- Baseline `52121273449` at `d49d47d3b`: Go job `161166478534` passed.
  Rust `161166478795` pending; distinguish a backoff failure by kind from
  compilation, formatting, startup or harness failure.
- Candidate `52121663825` at `3314454c3`: require both jobs, the pin check,
  formatting, locked build and `cargo test --locked -p temporal-history --lib
  standalone_retry` on Rust. Check both existing tests plus
  `timeout_replay_cannot_schedule_a_second_retry` and
  `timeout_retry_deadline_preserves_distinct_attempt_and_outcome` actually ran.
- Takeover `52122238340` at `8c9b1e622`: require both jobs. Go-first must
  swap Go → Rust for heartbeat, Rust → Go for start-to-close; Rust-first
  reverses both. Require exactly two takeover markers per job, unchanged
  persisted rows and the original deadline before pickup, and both final
  retry markers per job. A successful restart alone is insufficient.
- Every timeout leg checks stamp two, delivery no earlier than due, previous
  failure as cause, checkpoint on heartbeat, maximum-attempt exhaustion,
  stale completion rejection without row changes and a five-second quiet
  poll. No claim about unbounded suppression or cross-cluster failover.
