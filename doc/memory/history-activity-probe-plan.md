# Activity probes: coverage and integration gate

Notes only, based on `0514d1d0`. No trigger or probe change. Public dispatch
is held pending Go control `52061721568` on `7b8283fe`.

## Evidence boundaries

History audit `af0c30bb` (run `52060967399`, server `68ee3ba3`) listed eight
workflow activity RPCs without structured rows. Later paired scenario results
reported by the coordinator are separate evidence, not a revision of that audit:

| Audit gap | Later direct evidence | Outstanding |
| --- | --- | --- |
| PauseActivity, UnpauseActivity, ResetActivity, UpdateActivityOptions | Admin `52059086478` passed | Unknown explicit ID with missing mask differed in `52060835130`; fix rerun `52064385630` pending |
| RecordActivityTaskHeartbeat | By-ID `52059431782` passed | Real token after retry and stamp policy `52063333604` pending |
| RespondActivityTaskFailed, RespondActivityTaskCanceled | Terminal `52059774882` passed | Oversized public routes are indirect and cannot replace direct evidence |
| IsActivityTaskValid | `321623fb` adds direct true, false and closed errors | `52062899984` pending; false is successful transport, not rejection |

`RecordActivityTaskStarted` was a count flag, not an untested RPC. Its direct
race rerun `52064151940` and forced by-ID completion rerun `52064385630` must
stand independently: the public scenario cannot prove cache correctness.
No claims for standalone component references, clock fencing, concurrent late
heartbeats, replication or failover. Workflow-task failure is a separate branch.

## One future comparison, not three dispatches

1. Retrieve existing results first. If the public baseline fails, fix its
   oracle or harness before pairing; do not infer a Rust failure. Resolve any
   failed direct prerequisites before merging their fixes. Keep all tips.
2. Start from the integrated public code. Port the validity scenario, admin
   helper and pause dispatch/config from `321623fb`; port the enhanced paused
   heartbeat probe and stamp config from `1ea175e6`, not its predecessor too.
   Reconcile `evals/cmd/evals/main.go` selectors once. Retain the split
   `scheduleByIDActivity` helper used by the public branch. Do not replace the
   engine with an older branch, import standalone triggers, or invoke the
   production matrix in addition to the scoped runner.
3. After approval, use one branch-scoped job with one checkout, Go pin
   `6f1263af4e13f70502187053004d4680d582e043`, verified public probe blobs
   from `history-activity-public-integrated.md`, and one build of each binary.
   Use a single parameterized runner, fresh workflow/visibility databases per
   leg, and explicit environment per row. Run only these four pairs once on
   the same SHA; no separate public workflow or original live-heartbeat rerun.

| Scenario | Config under evals/config | Expected replacements per leg | Proof |
| --- | --- | --- | --- |
| `history_pause_heartbeat` | `matrix.yaml`, retry flag false | Go, original, Go | Eight unchanged-state rejections and matching stamp logs |
| `history_pause_heartbeat` | `activity-retry-stamp.yaml`, flag true | Go, original, Go | Same plus one increment on failure, separate unpause increment |
| `history_activity_validity` | `pause.yaml`, flag unset | Go, original, Go | Compare 27 ordered probes including exact closed error |
| `history_activity_force_public` | `matrix.yaml`, flag unset | Go | Both run selectors, all three oversized routes, replay and persisted outcomes |

4. Run all-Go before Rust-only History with Go peers per row. Skip a candidate
   if its own baseline fails; continue independent rows after successful builds.
   Verify revision, one selected iteration, executable paths, PIDs and takeover
   order. Save JSON and logs keyed by scenario, mode and side, plus run ID,
   attempt and comparison output. Keep prior-SHA passes distinct. For an audit
   refresh, export structured per-RPC labels with source and status details;
   do not count Frontend calls as direct or feed new revisions to the old pin.
