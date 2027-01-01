# Sixth integration with tiered reader checks

`wip/combined-e934919d1` starts at `e934919d1139bf81f6fd9b5148d0f1a452fd1ee9` and carries the previous evidence from `dbca57bfc`. The candidate is `8be8b927ba229a628770e78a851cace3889e92a4`, tree `525f014990e3e42f2813f60242bb7e810c6af8a9`. Keep the evidence commit separate from that tree.

The previous integrations used patches. Each left endpoint below is the previously integrated source tip and an ancestor of the right endpoint. Apply the ranges incrementally to avoid importing unrelated branch history. These focused Actions runs passed on the source lines.

| Area | Range | Focused run |
| --- | --- | --- |
| History | `bb97de930..dc22a8407` | [mapped tiered readers](https://github.com/auenkr/temporal-rs/actions/runs/53065009136) |
| Replication | `df3671c3a..163808f5f` | [terminal resend](https://github.com/auenkr/temporal-rs/actions/runs/53065424703) |
| Frontend | `60e04285e..d7942a6e8` | [driver pinned to 80a529620](https://github.com/auenkr/temporal-rs/actions/runs/53064789606) |
| Matching | `635a5290f..0c77703d4` | [fair cleanup](https://github.com/auenkr/temporal-rs/actions/runs/53063653036) |
| SQL | `8c80eda82..5b55740a0` | [persistence](https://github.com/auenkr/temporal-rs/actions/runs/53065849601) |
| Archival | `82d044d1b..6e5a58ac6` | [direct S3](https://github.com/auenkr/temporal-rs/actions/runs/53065212455) |
| Visibility | `d9d7855bd..cae8a1a6e` | [Elasticsearch](https://github.com/auenkr/temporal-rs/actions/runs/53061350427) |
| Scheduler | `adfe8b409..fb0d52875` | [callback binding](https://github.com/auenkr/temporal-rs/actions/runs/53059138033) |

From `25c91710a` take only `planned-transition.yml`, `planned_transition_test.go` under worker testdata and `worker-planned-transition.md`. The manual workflow copies the overlay directly into the harness. Promotion, ramp, rollback, outage, retry and cancellation runs linked in that note all passed. Exclude the separate migration seed, replay, scoped target, runtime and fault investigations from the older fork.

Keep the required reader policy opt-in. In global restore, raw reverse counts still select the local shard count by direction. Only a configured cancellation mapping overrides that choice. Keep the existing MySQL isolation checks and the S3 overlay under testdata. Apply Matching's scenario addition to the integrated workflow so the scheduler grant controls survive. Scheduler publication and binding stay behind `eval-scheduler-chain` and the committed fixture. The CI workflow is unchanged.

[Initial preflight](https://github.com/auenkr/temporal-rs/actions/runs/53067160161) passed Clippy, Go vet and tests but detected Rust formatting drift. Its patch reproduced the formatted tree before the scheduler workflow correction. [Final preflight](https://github.com/auenkr/temporal-rs/actions/runs/53067866971) checked out the exact candidate and produced the same tree after formatting. Go harness format, vet and tests, Rust format and locked workspace all-target Clippy with warnings denied passed. The driver stays on a separate branch.

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53068642711) was the only run on the candidate at verification. Attempt one passed both builds, workspace checks, baseline and seven Rust combinations. The affected selector skipped as expected for full coverage. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53068642711/job/164339263807) logged 23 reports with 22 passing scenarios each. All ten artifacts (two binaries and eight lane outputs) were nonempty, unexpired and tied to the exact candidate SHA. The standard matrix does not rerun the specialized manual probes.
