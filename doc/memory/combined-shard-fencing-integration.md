# Combined shard fencing, retry and dispatch integration

The integration branch `wip/dec31-combined-5a88fb6e3` starts at
`5a88fb6e356ada2129e7223abf34c5456f093dde`. Its tested head is
`5db38985fce1fc1c9f9efdb19ae093e4c1ea869a`, tree
`8dad8cdcd492538b0cd520e6c2f4db1661678db7`. Each source base was an
ancestor of its tip. The six incremental patches applied cleanly.

| Scope | Source range | Integrated commit |
| --- | --- | --- |
| [Matching drain](matching-partition-scale-dispatch.md) and [rate resume](matching-rate-resume.md) | bb49c00ff..1256a9899 | 7927db021 |
| [History shard fencing and Continue-As-New](history-activity-lag-promotion.md) | a85115471..b110c8951 | 8e9b66f9e |
| [Frontend retries and policy handling](frontend-workflow-id-policies.md) | 23b2edb6d..4677d167b | f534d5d26 |
| [Worker legacy acknowledgements](worker-deployment-legacy-equal-acks.md) | 934ec6283..d587e56f4 | 7dc02dd03 |
| [Scheduler exhausted target outcomes](scheduler-registration-lookup.md) | 8ab04dfdf..ffd2e347f | 5fc61d1e7 |
| [Rollout outage](frontend-rolling-postgres.md) and [prior CI evidence](combined-services-rollout-integration.md) | 5a88fb6e3..fa9002385 | 64badaab2 |

The scoped legacy Worker routing checks retain the revision and eviction gates.
The Matching crash and scale controls remain opt-in. CI, its reuse scripts,
the matrix workflow and cache actions are unchanged from the base.

[Initial preflight](https://github.com/auenkr/temporal-rs/actions/runs/53002431778)
reported a single rustfmt change to the SQL history append helper. Applying the
runner patch produced the tree above. [Exact checkout preflight](https://github.com/auenkr/temporal-rs/actions/runs/53003395502)
passed Go formatting, vet and tests, Rust workspace formatting and locked
all-target workspace Clippy with warnings denied on a separate helper branch.

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53004157658)
ran once in 27m12s. Workspace checks, both builds and all eight lanes passed.
Full dispatch skipped the affected selector as expected. The
[verifier](https://github.com/auenkr/temporal-rs/actions/runs/53004157658/job/164130948615)
read eight attempt-one artifacts and validated 23 reports with the expected
service selections and the same 22 passing scenarios each. All eight lane
artifacts and both binaries were nonempty, unexpired and tied to the tested SHA
at verification. Specialized fault and deployment results are recorded separately
in the source notes, including the unresolved intermittent Matching timeout.
