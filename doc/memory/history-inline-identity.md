# Persisted PEERS activity identity after eager dispatch

Pick only `84abe090cf4d930bfd2e9aec12dfc12d668f6daf` after the eager peer fixture. Parent `8633f1d2a` is an isolated reconstruction of tree `652bc6461f82c3902fd1aa80ae37af37090a1065` from retry-twenty plus `417b84cc3`, `4d2342d0d`, `b308423c2` and `9566494f4`. Do not pick the parent. If versioned peer controls are already present, retain those checks and scope the SQL join to the original four scenarios.

The existing eager check joins commands, grants, Matching starts and completion tokens. The patch adds a read-only SQL check using the reader from `c1fd25c4b`. Both implementations must now grant six original tasks inline across six distinct runs. The six fallback controls, mixed delivery and pre-start cancellation checks remain independent. Require exactly one schedule, attempt-one start and completion per original run, contiguous history, matching references, terminal status, next cursor and no pending activity. Expected schedule/start/completion/next IDs are 5/6/7/12 for workflow activity, child and three visibility runs, and 11/12/13/18 for cancellation cleanup. Compare activity IDs and multiplicity across sides while retaining physical versions for inspection.

Use the existing `history_eager_peers` Evals job once on the chosen candidate with one iteration, Go peers and Rust History against the Go baseline. Check existing jobs first. Serialize with other Evals jobs on that ref or use a dedicated same-SHA ref. Inspect `history-peers/activity-events.json` in the evals artifact alongside both call logs and listener proofs. This supplemental check leaves the strict all-scenario traces and checker unchanged. Prior run `52189622980` predates inline Rust grants. No result is claimed for this prepared patch pending base confirmation and consolidated verification.

M2 retains the 26-scenario versioned suite. Only the six original inline runs per side enter this SQL comparison.

## M2 verification before the four replacement cases

Actions 52378024273 at `322e9bc6d25a2786c9904d50db20e794cec44f8b` passed the 26-case comparison (job 162011000565, evals artifact 18084552840). Go and Rust each recorded 20 inline grants, 21 Matching starts, two pre-start cancellations, 41 completions and two legacy rejections. The SQL identity joins passed for all six original runs per side. This revision predates the 30-case suite and the ordered deployment mutation controls.
