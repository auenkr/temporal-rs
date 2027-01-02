# Batch 11 integration with growing History pagination

Branch `wip/combined-c5e2e6c84` starts at `c5e2e6c84c2344dcefc974a74b442362e1b3548c` and carries the separate batch 10 evidence from `9e35d5bd3`. The tested SHA is `52050a59d6000f02494306739e541dd0c78eb695`, tree `d08f2ec8d89dfd540a561fa5df6c2470194310b3`. Keep batch 11 evidence separate.

## Included ranges

Each left endpoint is an ancestor of its right endpoint and was integrated previously by patch. Apply only the incremental deltas. The following source checks passed.

| Area | Range | Source evidence |
| --- | --- | --- |
| Batch pagination | `0b86f1eb3..d9182f5a6` | [growing History](https://github.com/auenkr/temporal-rs/actions/runs/53094034305) |
| SQL | `26822d995..fbccc07a7` | [MySQL](https://github.com/auenkr/temporal-rs/actions/runs/53093854319) and [PostgreSQL](https://github.com/auenkr/temporal-rs/actions/runs/53094660979) |
| History readiness | `9c1036bed..daf376820` | [persisted reader check](https://github.com/auenkr/temporal-rs/actions/runs/53093732140) |
| Replication | `fe2e40982..9da61b688` | [same-pair progress](https://github.com/auenkr/temporal-rs/actions/runs/53095805521) |
| Scheduler | `49d8b5dbd..befa4e446` | [retry and Continue-As-New](https://github.com/auenkr/temporal-rs/actions/runs/53092615509) |
| Frontend | `da2321cca..a54413a35` | [driver pinned to f6ab4321b](https://github.com/auenkr/temporal-rs/actions/runs/53095061805) |

Keep the existing journal build flags and all prior dispatch choices. Add both scheduler choices with the existing feature and fixture guards. Preserve the SQL handshake listener alongside the Frontend replacement settings and the manual short-budget readiness control. The replication deadline returns the bound error directly. No rollout probes, temporary source triggers, unfinished branches or CI changes were imported.

## Merged verification

[Initial preflight](https://github.com/auenkr/temporal-rs/actions/runs/53097421509) passed Go vet and tests and strict Clippy but found three Rust formatting changes. Its patch reproduced the runner tree. [Final preflight](https://github.com/auenkr/temporal-rs/actions/runs/53098460089) checked out the exact tested SHA and reproduced the tree. Go harness formatting, vet and tests, Rust formatting and locked strict all-target workspace Clippy passed. The four separate Worker checks covered default, journal only, ECS only and both features.

[Worker recovery](https://github.com/auenkr/temporal-rs/actions/runs/53098500098) passed all 17 jobs with growing_history and rust_history enabled. Both oversized checkpoint cuts started on Rust History. The fixture distinguishes an exhausted continuation from a fresh read of the original run after cancellation. Coverage is limited to settled closure at page size one. [Replication](https://github.com/auenkr/temporal-rs/actions/runs/53098497220) passed the 2-to-4 sender-first cross-swap progress case. The bounded lookahead retains the last committed ACK while one independent delayed snapshot can progress. It does not establish backlog fairness. All 16 Worker artifacts and the replication artifact were nonempty, unexpired and matched the candidate.

[Scheduler regression](https://github.com/auenkr/temporal-rs/actions/runs/53098493881) passed both orders of retry and Continue-As-New with Rust History and Go peers. Both artifacts matched the candidate and were nonempty and unexpired. SQL, readiness and Frontend handoff probes retain their source-run evidence.

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53100081246) was the only full run for this SHA. It passed workspace checks, both builds, baseline and all seven Rust combinations on attempt one. The affected selector skipped as expected. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53100081246/job/164440016092) logged 23 reports with 22 passing scenarios each. Both binaries and all eight lane outputs matched the tested SHA and were nonempty and unexpired.
