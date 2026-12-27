# Timeout retry M2 handoff — pending verification

No integration until verification. Pinned Go: `6f1263af4e13f70502187053004d4680d582e043`.
Corrected SHA `d008686d699e5b348609a0869ba8150cbdf41001` supersedes the
five-file proposal. All three runs below were confirmed queued, not passed.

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
3. Apply eager admission `87903658d` (same change as `ca5107b47`, not both).
   Prefer the already resolved six-file delta `git diff c05b27011 d008686d6 -- rust`
   instead of steps 2–3. The engine delta is admission only; M7's scheduled
   dispatch handler remains unchanged. Non-eager retryable heartbeats remain guarded.
4. Evals: take only `activity_timeout_retry.go`, `activity_timeout_budget.go`
   and the two `standalone_timeout_retry` selector changes in `global_restore.go`
   under `evals/cmd/evals` from `d008686d6`. Do not apply a whole-tree diff:
   it would remove M7's failure swap checks in `activity_standalone_retry.go`.
5. Merge the three timeout inputs, kind selection, pin and exact gates from
   `history-standalone-retry.yml`. Keep M7's restart axis and `RETRY_RESTART`
   for failure jobs only. Timeout modes use one neutral restart value, two
   initial owners and two kinds with fail-fast disabled; build Rust for either
   Rust owner and every takeover. Retain four failure jobs. Take the three
   timeout callers as manual-only, without the verification push triggers.

## Evidence required

- Baseline `52121273449` at `d49d47d3b`: Go job `161166478534` passed.
  Rust `161166478795` failed heartbeat admission and stayed Started on
  attempt one for StartToClose. Candidate `52121663825` at `3314454c3` Rust
  `161167722835` passed four focused tests but reported Heartbeat Unimplemented;
  the marker gate was skipped. Earlier takeover `52122238340` and budget
  `52122741538` also predate the admission correction.
- Same-owner `52123298060`: four jobs, one exact retry marker each.
- Takeover `52123297999`: four jobs, one exact takeover and one retry marker
  each. Both directions for each kind must retain rows and deadline before pickup.
- Budget `52123298021`: four jobs, each with one budget marker and no retry
  marker. Require attempt one, retry Timeout, ScheduleToClose outcome distinct
  from LastFailure, and no delivery until five seconds beyond rejected due.
- Require the Go pin and all applicable formatting, locked build and four
  `standalone_retry` tests, including `timeout_replay_cannot_schedule_a_second_retry`
  and `timeout_retry_deadline_preserves_distinct_attempt_and_outcome`.
- Same-owner and takeover legs check stamp two, delivery no earlier than due, previous
  failure as cause, checkpoint on heartbeat, maximum-attempt exhaustion,
  stale completion rejection without row changes and a five-second quiet
  poll. No claim about unbounded suppression or cross-cluster failover.
