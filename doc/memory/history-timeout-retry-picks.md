# Timeout retry M2 handoff — eager retry and takeover verified

Pinned Go: `6f1263af4e13f70502187053004d4680d582e043`.
Corrected SHA `d008686d699e5b348609a0869ba8150cbdf41001` supersedes the
five-file proposal. **8/8 eager retry jobs passed** across same-owner and
takeover comparisons. The separate 4/4 budget result uses the same production code.

## Separate budget evidence and exclusion

Budget `52123298021` passed both Rust jobs but failed the terminal response
comparison in Go jobs `161172919766` and `161172920025`. Diagnostics
`52125827056` on `7db68baa4` passed 4/4. Only the positive approximate
state-size estimate changed on Go (Heartbeat 1079→1104, StartToClose
982→1007). No Rust fields changed. Outcomes and execution/CHASM columns
were unchanged after stale completion and after polling through rejected
due +5s, with versions 4→4 and 3→3 respectively on both owners. Keep the
positive-size-only allowance conditional on these exact stability checks.
See `a3241b646` for details. Exclude non-eager `38ad53006`: corrected
control `52126330706` passed Go but Rust `161182638971` rejected retryable
heartbeat; fix `52128199725` at `1b32d3b12` is pending.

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
4. Evals: take `activity_timeout_budget.go` from `7db68baa4`. Take `activity_timeout_retry.go`
   and the two `standalone_timeout_retry` selector changes in `global_restore.go`
   under `evals/cmd/evals` from `d008686d6`. Do not apply a whole-tree diff:
   it would remove M7's failure swap checks in `activity_standalone_retry.go`.
5. Merge the three timeout inputs, kind selection, pin and exact gates from
   `history-standalone-retry.yml`. Keep M7's restart axis and `RETRY_RESTART`
   for failure jobs only. Timeout modes use one neutral restart value, two
   initial owners and two kinds with fail-fast disabled; build Rust for either
   Rust owner and every takeover. Retain four failure jobs. Take the three
   timeout callers as manual-only, without the verification push triggers.

## Verified eager retry evidence

- Baseline `52121273449` at `d49d47d3b`: Go job `161166478534` passed.
  Rust `161166478795` failed heartbeat admission and stayed Started on
  attempt one for StartToClose. Candidate `52121663825` at `3314454c3` Rust
  `161167722835` passed four focused tests but reported Heartbeat Unimplemented;
  the marker gate was skipped. Earlier takeover `52122238340` and budget
  `52122741538` also predate the admission correction.
- [Same-owner 52123298060](https://github.com/auenkr/temporal-rs/actions/runs/52123298060):
  4/4 passed, Heartbeat and StartToClose on both Go and Rust History.
- [Takeover 52123297999](https://github.com/auenkr/temporal-rs/actions/runs/52123297999):
  4/4 passed, Go → Rust and Rust → Go for each timeout. Each job required
  one takeover and one retry marker, unchanged CHASM rows and the saved
  dispatch deadline before pickup by the replacement owner.
- The workflows gate on the Go pin and applicable formatting, locked build and four
  `standalone_retry` tests, including `timeout_replay_cannot_schedule_a_second_retry`
  and `timeout_retry_deadline_preserves_distinct_attempt_and_outcome`.
- Same-owner and takeover legs check stamp two, delivery no earlier than due, previous
  failure as cause, checkpoint on heartbeat, maximum-attempt exhaustion,
  stale completion rejection without row changes and a five-second quiet
  poll. No claim about unbounded suppression or cross-cluster failover.
