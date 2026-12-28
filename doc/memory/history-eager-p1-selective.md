# P1 eager dispatch audit on M2 retry twenty

M2 confirmed `666fac346a32952c7aa26e4553443c2d8d32107a` as the integration
head. It includes the standalone retry and partition probes and older eager
timeout and takeover selectors. It lacks the consolidated workflow activity
dispatch, the eager peer fixture and all four mixed replacement selectors.
The existing twenty-case standalone result `52189149529` belongs to that base.

Selective picks for this exact base, in order, on `t3/m1-p1-eager-selective`:

1. `417b84cc3c8506f483694fa2d67f3a2da3737de7` contains only the six Rust
   files from `f3cba9981` (equivalent runtime in `3bcc86d44`). Skip if that
   runtime is already present. It leaves standalone retries and the versioned
   pickup files `engine/activity.rs` and `engine/tasks.rs` unchanged. The
   visibility change is in the distinct `workflow/mutable_state/tasks.rs`.
2. `4d2342d0d47ba2b7a98926f8674fc8971f178dd7` contains the peer and mixed
   evaluations plus workflow wiring. It includes the evaluation portions of
   `f3cba9981`, `5cc72c637`, `f0f94e5ac`, `4669760c6`, `b36755404` and
   `ca48cb14c`. Do not stack those again. If consolidated peers are already
   present, take only the five subsequent mixed picks from the original series.

Apply the baseline peer support before versioned extensions. Preserve the
extended trace fields and assertions in `history-eager.go.inc` and
`history-eager.py` and union the selector and formatting changes in `evals.yml`
when combining later versioned work. The separate stamp, redirect, deployment
and lost-reply changes are outside this delta. Never replace the integration
tree with those branches. M2 owns integration and final verification.

Git comparison of `4d2342d0` with `ca48cb14c` found only a memory note
missing, restored alongside this audit. The Rust, evals and .github trees
match exactly. No new CI dispatch. [Eleven mixed lanes](history-eager-mixed-reconcile.md)
passed on `b36755404` in `52189886642`. [Four sole-Matching lanes](history-eager-both-inline.md)
passed on `ca48cb14c` in `52193154377`. The latter run exercised only the
new selector. These results do not establish a run on the repackaged SHA,
M2 head or a combined versioned candidate.
