# M2 heartbeat integration order

Planning only. Do not merge the run branches wholesale. Recovery and input
coverage diverge at c3548f66; neither tip contains the other's complete suite.
Use the following order on the target M2 tree, retaining unrelated edits.

1. **Capability once.** Inspect ordinary start in `engine/tasks.rs`. If the
   queue is already gated by `supports_workflow_heartbeat_notification` (M2
   pick af857e64 or full 57a01519), leave it alone. Otherwise take that hunk
   from 57a01519 once. Bring in any missing non-Rust capability fixture,
   registration, caller and reusable input from 57a01519; 275cf594 is its
   note prerequisite. Do not also apply af857e64. Inline inheritance stays
   unchanged. Cancellation 4f5a9c94 is independent, not a prerequisite.
2. **Signal probe.** Apply 67335c16 after capability registration. Keep both
   scenario names in `evals/cmd/evals/main.go`, the dispatch YAML config,
   paired scenario and the reusable workflow's trace overlay. Do not replay
   empty trigger 91610617. Keep one dispatch caller, not a caller per run.
3. **Sender.** Apply 06888350 once, including the reload regression. Merge
   `services/history.rs` by hunk: retain M2 readiness and cancellation settings,
   install the notifier on the existing cache and share the request encoder.
   Keep the active post-commit and clean Update release guards together.
4. **Rollback.** Apply 1cb2db6f after the sender. Preserve the extracted cache
   fixture and both named test checks, including their trace artifacts. Carry
   c3548f66's baseline note; it is the fork point, not a second sender.
5. **Failure then recovery.** Apply 3abce89f, then 527a1b12 (scope note),
   then 82f2a753. Skip the branch trigger edits of 4e64a7d1 and cc833a14;
   port their evidence separately. Resolve note context against cc833a14 if
   needed. Keep `WHN_FAILURE_CONTROLS=1` and the combined Matching overlay:
   one-shot recovery rejection precedes `WHN_SEND`; stall and permanent
   Unavailable follow it. Changing that order changes the count assertions.
6. **Inputs.** Take the net c3548f66..93b536fd fixture delta, not 7911cdd0
   plus the net delta. Add final `history_heartbeat_inputs.go` and the activity
   note. Insert the six-cell loop into `history_heartbeat_dispatch.go` alongside
   the existing failure/recovery block after the ordinary capability loop.
   Keep the five-argument delivery helper and its fault argument. Do not copy
   the input branch's entire scenario, caller or reusable workflow over the
   recovery versions. No intermediate `history_heartbeat_activity.go` remains.

## One verification entry point

Keep `history_heartbeat_capability` and `history_heartbeat_dispatch` distinct.
Both reusable inputs default false; never set both true in one invocation:
the later GITHUB_ENV selection overwrites the earlier one. Preserve unrelated
M2 selectors and the default deletion path. Use one explicitly authorized
dispatch caller with only `heartbeat_dispatch: true`; remove experimental
push branch lists from the integrated caller. If capability needs rechecking,
use its own invocation without the dispatch config or fault overlay.

Replace the `t3/history-heartbeat-inputs-run` ref condition on the six-marker
check with the consolidated dispatch input. Require both owner traces to
show four signal controls, stall and Unavailable, one-shot recovery and six
input cells. Verify Go peers, fresh PostgreSQL per owner, exact scenario JSON,
both named Rust regressions and retained traces. Check the combined duration
against the three-minute scenario limit. No combined pass is implied by
isolated runs; verify the final integrated tree only after authorization.

## Evidence checkpoint

- Capability 52069212306 passed. Baseline 52069684680 passed Go and missed
  the eligible Rust notification. These are not sender verification results.
- Await independent outcomes: sender/rollback 52070859606 (c3548f66),
  faults 52071197225 (4e64a7d1), recovery 52071734801 (cc833a14), inputs
  52072256295 (93b536fd). The last was confirmed queued. Incorporate any
  proven follow-up fixes at the relevant step before integration.
