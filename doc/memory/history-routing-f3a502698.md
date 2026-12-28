# History inventory at f3a502698

M2 identified `wip/m2-combined-worker-lease` at `f3a5026980573e6e946baeaf883143329d4c1c14` as the updated integration base. This supersedes the [ee8288075 pick list](history-routing-ee8288075.md). Go remains pinned at `6f1263af4e13f70502187053004d4680d582e043`. This audit used source and retained Actions evidence only.

**All 14 additional routes have handlers.** The seven formerly outstanding routes are integrated. Do not reapply those picks. Under rust/crates/temporal-history/src/handler, standalone.rs now implements all seven activity operations including Terminate at line 151. nexus.rs implements Terminate, Delete and Describe at lines 18, 39 and 63. scheduler.rs implements Update and ListScheduleMatchingTimes at 46 and 62. worker_group.rs and namespace_mutation.rs implement RecordHeartbeat and TriggerNamespaceMutation. The latter two services are registered in temporal-server/src/services/history.rs at 332 and 336.

The consolidated ledger in `56f24b5c4`'s follow-up notes (doc/memory/history-pages-terminal-candidate.md on M2) lists 13 routes. It omits DescribeNexusOperation, which passed separately at `ee8288075` in [52276200830](https://github.com/auenkr/temporal-rs/actions/runs/52276200830) and [52276207287](https://github.com/auenkr/temporal-rs/actions/runs/52276207287). This explains the different denominators. No single 14-route run is claimed. Automatic and public Worker lease comparisons 52400335905 and 52400335980 at `4225dfc6a` add no strict RPC credit.

**Strict evidence remains revision-specific.** [Checker 52387643275](https://github.com/auenkr/temporal-rs/actions/runs/52387643275), artifact 18086968919, measured `56f24b5c4` using HANDOFF 52382888383, SYNC 52382893464 and PEERS 52382899015. Of 79 methods, 70 had paired successes, two were rejection-only and seven were unobserved. The nine names match the prior audit. Four unmatched DescribeWorkflowExecution rows remain visible. No strict tally was found on `f3a502698`. Completion pages and displaced terminal handling already landed before the measured revision.

## Dispatch follow-ups

M2 already includes the selective eager work. Reconcile the following deltas selectively, preserving M2's later changes.

1. `65e41eff0` adds workflow directive checks, modern options precedence, normal transition start and pinned rejection. [52241026599](https://github.com/auenkr/temporal-rs/actions/runs/52241026599) passed. M2 tasks.rs:145 still rejects versioned legacy deployment series and nonempty limiters. This pick retains the limiter rejection.
2. `7bdf01f05` and `291c0e9c4` cover workflow-backed activity pickup, transition deferral and replay bookkeeping. [52243838012](https://github.com/auenkr/temporal-rs/actions/runs/52243838012) passed. M2 activity.rs:206 still rejects versioned legacy deployment series.
3. `e6123dd19` and `48c20e564` add the ramp and post-transition comparison. [52245638995](https://github.com/auenkr/temporal-rs/actions/runs/52245638995) passed. The descendant `91f8237af` retains the workflow limiter guard. None of these isolated runs proves combined dispatch behavior on M2.
