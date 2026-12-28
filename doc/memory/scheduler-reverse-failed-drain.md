# Reverse scheduler migration: failed blocker and BUFFER_ALL

Base `a6bd76692` on `t3/m1-scheduler-reverse-drain`. The existing `scheduler_to_workflow_drain` now runs two separate schedules: the original no-result success and a failed blocker with a run-specific non-retryable `DrainBlocker` application failure. Pause-on-failure is off. Go attaches the real internal Nexus callback and exports to V1. History alone changes Go → Rust → Go in the candidate; the control restarts Go. V1 watches the blocker and owns deferred dispatch independently of the closed CHASM scheduler.

[Baseline 52132753030](https://github.com/auenkr/temporal-rs/actions/runs/52132753030/job/161203213084): pinned Go passed both; mixed success passed but Rust rejected the failure command with `unsupported callback tree or task`. The callback mutation guard only allowed completed workflows and invocation only mapped successful workflow results. Rust now permits failed status for internal scheduler callbacks and sends the workflow failure as the internal completion outcome. Existing exact namespace, request, scheduler-root run and token checks remain. External failed callback handling is not enabled.

[Paired release run 52136344473](https://github.com/auenkr/temporal-rs/actions/runs/52136344473/job/161214725060) passed at `8b82591fc1cc4ee58341b652e2a7c4a02238a173`, including focused formatting checks. All four schedules reported a successful callback on attempt one and exactly two successful targets. SQL counts were zero before blocker close, one while the first target was open on both sides of handback, then two. The mixed failed schedule drained nominal 16:33:13Z then 16:33:12Z in enqueue order, runs `46280419b7b0414aba59b96e277dd5e2` and `01a2b859aa2b7955bdaf567d64aaab46`. Both lanes matched the exact history failure and retained LastCompletionResult before drain and after handback, full invoker including status and close time, unchanged closed source and same V1 owner. A failed workflow is not a failed callback delivery.

M2: take `f2a7907ec` (eval) and `8b82591fc` (Rust); omit isolated runner `4f3f47a67`. One iteration per lane. No claims for timeout, cancellation, pause-on-failure, Rust registration or callback retry faults.

## Combined M2 verification

[Actions 52244912497, job 161562643973](https://github.com/auenkr/temporal-rs/actions/runs/52244912497/job/161562643973)
passed on `4db5a17e3` with the standard Evals workflow, scenario
`scheduler_to_workflow_drain`, one iteration. The integration layered the
drain prerequisite through `a6bd76692` over the existing active crash checks,
then applied the eval and Rust fix as `e8dd9c4af` and `554e708ed`. It retains
the separate crash selector and excludes the branch runner.

Go and Go → Rust → Go each recorded Completed and Failed. All four logs
showed one successful callback on attempt one, two deferred entries, and
two completed targets in enqueue order. The mixed failed blocker was
`01a2bb87-62b8-7ee6-a022-edbeaae4359a`. Artifact `18030891577` holds the
paired results. This run did not exercise the separate mid-export crash.
