# Startup, History continuity and service integration

Branch `wip/dec31-combined-5db38985f` starts at main `5db38985fce1fc1c9f9efdb19ae093e4c1ea869a`. The tested head is `b9de5c6dfd0f1aa696134ac51c0ecbb31b9f06a8`, tree `857cc61287463c0c9a8fcf164c36d0e30f0d58d6`. Commit 8924796f6 carries the [previous integration evidence](combined-shard-fencing-integration.md) from 5ebf59a61. Each source base was an ancestor of its requested tip. The incremental patches applied cleanly without merging older experiments or later branch work.

| Scope | Source range | Integrated commit |
| --- | --- | --- |
| [Startup shutdown](history-metadata-shutdown.md) and [rollout recovery](frontend-rolling-overlapping-crash.md) | fa9002385..ca360f7e8 | e28848fa9 |
| [History reader continuity and import](history-reader-readiness.md) | b110c8951..a1b3fc1f5 | bf8666899 |
| [Scoped Worker controller lifecycle](worker-deployment-separate-controller.md) | d587e56f4..cccad15dd | 73cc8d32e |
| [Scheduler transfer and grant controls](scheduler-registration-lookup.md) | ffd2e347f..24849906f | 63d0733f3 |
| [Frontend Update-with-Start and link validation](frontend-workflow-id-policies.md) | 4677d167b..b48b96bcf | 17fb91790 |
| [Matching post-drain receipts](matching-partition-scale-dispatch.md) | 5ebf59a61..fc2be82a0 | 320de866a |

The scheduler grant module and the grant path in History start remain gated by eval-scheduler-chain. The controller requires matching registration, deletion and namespace selectors and validates the evals-deployment UUID namespace. Shared polling remains disabled. The main CI and evaluation matrix workflows, reuse scripts and cache actions are unchanged. The production matrix script adds checks under the optional scheduler transfer scenario.

[First preflight](https://github.com/auenkr/temporal-rs/actions/runs/53026504011) reported formatting differences in five History files. Applying the Actions rustfmt patch produced the tree above. [Exact checkout preflight](https://github.com/auenkr/temporal-rs/actions/runs/53027536648) passed Go formatting, vet and tests, Rust workspace formatting and locked all-target workspace Clippy with warnings denied.

[Full CI 53028523855](https://github.com/auenkr/temporal-rs/actions/runs/53028523855) was the only CI run for this SHA at verification. Attempt one passed workspace checks, both builds and all eight lanes. Full dispatch skipped the affected selector as expected. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53028523855/job/164209325835) read all eight attempt-one evaluation artifacts and confirmed 23 reports with the expected service selections and the same 22 passing scenarios each. These artifacts and both binaries were nonempty, unexpired and tied to the tested head at verification.

The standard matrix includes isolated Worker comparisons. The focused outage, transfer, import, controller and receipt experiments have separate evidence in the source notes. The green run does not establish production readiness for gated experiments.
