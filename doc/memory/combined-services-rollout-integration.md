# Combined services and rollout integration

Branch `wip/dec31-combined-158fb1f1a` starts at main `158fb1f1aadd3cce63849f11613ba07f4dbd2f87`. The tested head is `5a88fb6e356ada2129e7223abf34c5456f093dde`, tree `1765a721c3eb50ca96a06e3cf36bd69d5af91617`. Commit 321f2429f carries [prior integration evidence](matching-frontend-history-deployment-integration.md) from d4de7ef8c. The six ranges below exclude already integrated work and later experiments.

| Scope | Source range | Integrated commit |
| --- | --- | --- |
| [Frontend delayed workflows](frontend-delayed-workflow-requests.md), signed durations and Nexus HTTP/2 | a69bb78a6..23b2edb6d | b6b6d4a5f |
| [History checkpoint replay and liveness](history-activity-lag-promotion.md) | 585fc0cd7..a85115471 | 60853a640 |
| [Scoped Worker deployment takeover](worker-deployment-legacy-registration.md) | f0d820c14..934ec6283 | 0eb0dcbdd |
| [Scheduler transfer retries and closure](scheduler-registration-lookup.md) | e5406c16d..8ab04dfdf | 698e58a91 |
| [Matching dispatch backlog](matching-partition-scale-dispatch.md) | d4de7ef8c..bb49c00ff | 8d2356a03 |
| [Frontend rollout through Rust History crash](frontend-rolling-history-crash.md) | 68ab2e943..97be950cf | 44c8ae0a6 |

The scoped Worker path retains namespace, revision and capacity guards. Shared polling remains disabled. Scheduler response loss is gated by the eval-scheduler-chain feature, workflow prefix and injection flag. The main CI workflow, reuse logic, matrix workflow and build cache actions remain unchanged.

[First preflight](https://github.com/auenkr/temporal-rs/actions/runs/52991138929) found a rustfmt delta in the History replication receiver. Applying its formatting patch produced the exact runner tree above. [Corrected preflight](https://github.com/auenkr/temporal-rs/actions/runs/52992059989) checked out the tested head from a separate helper branch and passed Go formatting, vet and tests, Rust workspace formatting, and locked all-target workspace Clippy with warnings denied.

[Full CI 52992704569](https://github.com/auenkr/temporal-rs/actions/runs/52992704569) was dispatched once after preflight passed. Attempt one passed workspace checks, both builds and all eight lanes. Full dispatch skipped the affected selector as expected. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/52992704569/job/164092290740) confirmed the expected service combinations and matching scenario sets for 23 reports, each with 22 passing scenarios. All eight attempt-one lane artifacts and bin-go and bin-rust were nonempty, unexpired and associated with the tested head at verification.

The matrix includes isolated Worker comparisons. Specialized rollout faults, replication probes and provider scenarios have separate focused results in the linked source notes. This evidence commit is separate from the tested head.
