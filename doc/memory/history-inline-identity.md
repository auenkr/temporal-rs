# Persisted PEERS activity identity after eager dispatch

Pick only `84abe090cf4d930bfd2e9aec12dfc12d668f6daf` after the eager peer fixture. Parent `8633f1d2a` is an isolated reconstruction of tree `652bc6461f82c3902fd1aa80ae37af37090a1065` from retry-twenty plus `417b84cc3`, `4d2342d0d`, `b308423c2` and `9566494f4`. Do not pick the parent. If versioned peer controls are already present, retain those checks and scope the SQL join to the original four scenarios.

The existing eager check joins commands, grants, Matching starts and completion tokens. The patch adds a read-only SQL check using the reader from `c1fd25c4b`. Both implementations must now grant six original tasks inline across six distinct runs. The six fallback controls, mixed delivery and pre-start cancellation checks remain independent. Require exactly one schedule, attempt-one start and completion per original run, contiguous history, matching references, terminal status, next cursor and no pending activity. Expected schedule/start/completion/next IDs are 5/6/7/12 for workflow activity, child and three visibility runs, and 11/12/13/18 for cancellation cleanup. Compare activity IDs and multiplicity across sides while retaining physical versions for inspection.

Use the existing `history_eager_peers` Evals job once on the chosen candidate with one iteration, Go peers and Rust History against the Go baseline. Check existing jobs first. Serialize with other Evals jobs on that ref or use a dedicated same-SHA ref. Inspect `history-peers/activity-events.json` in the evals artifact alongside both call logs and listener proofs. This supplemental check leaves the strict all-scenario traces and checker unchanged. Prior run `52189622980` predates inline Rust grants. No result is claimed for this prepared patch pending base confirmation and consolidated verification.

## Versioned and rollout composition

Source audit on retry-twenty with P0 `b308423c2` and `9566494f4`, eager `417b84cc3` and `4d2342d0d`, then `42f063d34`, `22bc12f73`, `1070b4e42` and `84abe090c`. Git found one conflicting hunk in `evals/scripts/history-eager.py`. All 23 P0 blobs are unchanged, including the strict checker and child fixture. `11fe629aa` adds documentation only.

Keep the versioned side of that hunk through the dynamic totals print, including the destination denial, three workflow-task completions per rollout or replacement and one partial grant log per partial scenario. From the identity side omit the stale nine-grant summary and append everything from the SQL join comment onward. Keep the join inside the per-side loop and the final event comparison and JSON output outside. Retain the automatically merged `subprocess` import, `focused = expected.copy()` before any controls, `persisted = {}` and the new Go reader. Selecting either whole file loses assertions.

| Expected per side | Scenarios | Inline | Matching | Completed |
| --- | ---: | ---: | ---: | ---: |
| Eager `4d2342d0d` | 12 | 9 | 7 | 16 |
| With `22bc12f73` | 22 | 16 | 17 | 33 |
| With `1070b4e42` and identity join | 30 | 24 | 25 | 49 |

The final 51 accepted scheduling requests include two removed before delivery. Two legacy cross-queue rejections are separate. Of the 24 inline grants exactly six from the original four scenarios enter SQL verification per side. Their six unique runs are tied to attempt-one completion tokens by scenario, run, activity and scheduled event. The persisted event checks above cover twelve runs across both sides. Physical versions are recorded separately.

The ten deployment scenarios comprise two base, two partial, two rollout and four replacement cases. Each contributes one grant and one Matching pickup. The six rollout and replacement cases require 18 workflow-task completions per side. Check five distinct History PIDs and stable peers, with pinned blue and auto-upgrade changing to green after the initial task. The older 27-scenario rollout run `52195287066` is separate evidence.

`history_eager_peers` includes all versioned and rollout cases. `history_eager_mixed_matrix` expands to `history_eager_mixed_swap`, `history_eager_mixed_partial` and `history_eager_matching_first` (11 lanes total). `history_eager_both_inline` remains separate (four lanes). Preserve the restricted request shape for `mixed-deliver` and `mixed-complete`. Strict PEERS uses `all` with History tracing, HANDOFF and SYNC use `history_handoff` and `history_sync` without tracing, and `history_record_child` stays in its own workflow. No workloads or CI ran for this audit. All counts here are source expectations.
