# M2 heartbeat integration order

Candidate `t3/history-heartbeat-m2-candidate` comprises 90a50a79 and deacedc6 on
1861715e363d7651d98ee6a60a53970962307800. Use its delta **instead of**
replaying the historical steps below. That base already includes 57a01519
and namespace cancellation gating. No change to ordinary starts, readiness,
reactivation retries, cancellation or activity size settings. Only source
inspection was performed locally. `t3/history-heartbeat-m2-run` adds one
branch-specific push trigger for the unchanged deacedc6 checks. The combined
run 52073031671 at e9ce6140 was last reported running, not passed. The candidate
itself retains its manual-only caller.

## Minimal picks for M2 b0a30e994

Source comparison against b0a30e9945879c1fe4b6d0a169f1649be8cd200a, not a
trial merge or build. Common base is 1861715e3. Apply in order:

1. `90a50a795358a13ea6bd856602c4de99f52d8b09` — sender, regressions,
   combined fixtures and M2 string selector.
2. `deacedc6bba3afca23762b1679fc3e31ed66549b` — fail-closed caller,
   separate fault success lines and exact evidence checks. Keep these together.

The only overlapping modified path is `evals/cmd/evals/main.go`. M2 added
`history_activity_expiration` after `history_unbind_session`; the candidate
adds `history_heartbeat_dispatch` after `history_sticky_roundtrip` before
`history_heartbeat_capability`. Both insertion contexts remain intact. Keep
all three selectors; do not replace the registry wholesale. M2's reusable
workflow is unchanged from the common base, and no dispatch caller existed
on that target. No textual conflict expected. Do not pick af857e64, 57a01519,
the historical fixture commits, or e9ce6140 (run-only trigger plus evidence).
This evidence update is optional documentation, not a third code dependency.

Do not merge the run branches wholesale. Recovery and input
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

The M2 base replaced the original booleans with one `inputs.scenario` string.
The manual-only delivery caller sets `scenario: history_heartbeat_dispatch`.
The existing `history_heartbeat_capability` caller stays separate. Neither
the default history_delete path nor RETEST selects the dispatch overlay.
Only the dispatch scenario sets WHN_FAILURE_CONTROLS and the WHN config.
The shared artifact step retains JSON and traces under the scenario name.

The six-marker check uses the scenario instead of an experimental branch.
Each owner must emit exactly one of each of 13 success lines (four signal,
six input, two fault and one recovery). Fault timing is diagnostic only.
The manual caller requires a successful reusable job and a nonempty exact
output set only after both literal scenario/owner reports, both traces and
both fully qualified Rust tests pass. A default deletion run cannot supply it.
Reload and rollback are Rust-only library checks run once each, not Go RPC
cases. Their separate traces require the exact named test result. Both owners
must independently
show four signal controls, stall and Unavailable, one-shot recovery and six
input cells. Verify Go peers, fresh PostgreSQL per owner, exact scenario JSON,
both named Rust regressions and retained traces. Check the combined duration
against the three-minute scenario limit. No combined pass is implied by
isolated runs; verify the final integrated tree only after authorization.

## Evidence checkpoint

- Capability 52069212306 passed. Baseline 52069684680 passed Go and missed
  the eligible Rust notification. These are not sender verification results.
- Coordinator confirmed Go History, Rust History, reload and rollback steps
  passed in 52070859606 (c3548f66). This establishes the original signal
  comparison and both Rust regressions, not the expanded 13-case suite.
- Coordinator confirmed isolated stall and Unavailable run 52071197225
  (4e64a7d1) passed. This does not establish recovery after a dropped send.
- Coordinator confirmed recovery 52071734801 (cc833a14) and all six input
  cases 52072256295 (93b536fd) passed. Neither is a combined-suite result.
- Metrics 52074055281 queued at bf0da0d8 (implementation c46c41df), a
  separate descendant of deacedc6. Do not add it to the minimal picks on
  queue status alone. Combined 52073031671 does not contain the metrics patch.
