# Versioned dispatch on selective P1 eager support

Use `t3/m1-p1-versioned-selective` after [selective eager](history-eager-p1-selective.md)
`11fe629aa` on M2 `666fac346`. M2 owns integration. These picks replace the
corresponding M5 changes through `347252dcd`. Apply each change once.

1. `42f063d343800a5f1ec535e4234727b9d407629a` contains the combined runtime
   changes of `dd8ef2cbc`, `da3586766` and `347252dcd`. Git comparison found
   the same starting files as M5 `ff79cb84c` and identical final files to
   `347252dcd` for `engine/activity.rs` and `engine/tasks.rs`. These paths
   are disjoint from the six selective eager runtime paths. Both stamp filters
   require `use_versioning`. Redirect information, deployment targets and
   revision handling remain wired. Legacy deployment-series capability and
   workflow limiter guards remain. Standalone validity, timers and retries
   are untouched.
2. `22bc12f733358e3c271f8e713b45a43f795b619f` combines only the dependent
   evaluations and wiring. The three named commits alone cannot recreate the
   comparisons. `6dd5486d3` introduces the versioned fixture. `66ae3d7cc`,
   `bef09d86f` and `0002d1c1e` supply cross-queue, distinct destination and
   redirect checks. The two Go scenario files match `347252dcd`.

The peer selector runs the existing paused, mixed and cancellation controls
before VersionedEager. The checker retains the two removed schedules and
requires the survivor at event 6, the mixed 5/7 grants and 6 fallback, exact
legacy rejection messages, redirect workers and deployment builds. The
Matching overlay retains both the mixed priority batch and destination denial.
Only mixed-deliver and mixed-complete keep the original two-field request
objects because the takeover checker compares exact objects. Peer requests
also carry queue and compatibility. The mixed checker is unchanged. Both
formatting file lists and dynamic configuration include both sets of fixtures.

M5 owns the subsequent partial deployment and rollout series after `347252dcd`.
Keep `211984c48`, the rollout sequence through `1498b924a` and replacement
work `92815a0c1` separate. When bringing them forward preserve the mixed
controls in the checker, keep VersionedEager after HistoryEagerCancel and
retain the replacement listener windows. Do not overwrite newer rollout files
with the baseline evaluation pick. No rollout code was changed here.

Source reconciliation only. No CI dispatched. M5 run `52188554692` covers
stable deployments on its own branch. `52193036995` covers simulated current
changes on `1498b924a`. Neither proves this combination. M2 should use the
final candidate's `history_eager_peers` result for combined evidence. No real
rollout, competing poll or standalone retry result is inferred here.
