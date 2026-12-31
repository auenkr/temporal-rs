# History replay, Matching query aliases and scheduler queue redelivery

The combined branch wip/dec31-combined-7d1f31bdc is pinned at
bd4f5375c598c69162fcb88f69d55793b2a34fd4. It starts at 7d1f31bdc, which
includes the Go diagnostic fix 87e2e07ca and the [previous integration
evidence](frontend-sql-history-scheduler-integration.md). Each source
range starts at an ancestor of its tip. The three deltas applied cleanly.

| Area | Source range | Integrated commit |
| --- | --- | --- |
| [History replay and receiver restart](history-accepted-update-failover.md) | a5df8474d..70a044bd9 | e3d273f8d |
| [Matching raw query pagination and aliases](matching-query-raw-pages.md) | 3e079e939..bbb83a314 | 5733bb3c7 |
| [Scheduler queue redelivery](scheduler-registration-lookup.md) | c01aa876a..e5406c16d | bd4f5375c |

The reverse History diagnostic retains the pointer to the protobuf. The
scheduler queue hold remains gated by eval-scheduler-chain. Main's CI
reuse, shared store fallback and matrix verification are unchanged.

[Preflight 52971303128](https://github.com/auenkr/temporal-rs/actions/runs/52971303128)
checked out the exact candidate from a separate workflow branch. Go and
Rust formatting returned the unchanged tree ba622dfd7c0fad3f1d2ba11a9690f634270eb02d.
Go vet and tests passed across the evals module. Locked Rust workspace
Clippy passed for all targets with warnings denied.

[Full CI 52972110856](https://github.com/auenkr/temporal-rs/actions/runs/52972110856)
was the only CI dispatch found for this SHA. Attempt one passed in 22m06s
with the workspace check, both builds and all eight lanes green. The
affected selector skipped as expected for full dispatch. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/52972110856/job/164020777647)
selected eight attempt-one artifacts and verified 23 reports at the
candidate SHA, each with the expected service selection and the same 22
passing scenarios. All eight lane archives plus bin-go and bin-rust were
nonempty, unexpired and linked to the candidate at inspection. No retry
was needed. Focused fault injection and recovery experiments are recorded
in their source notes and are outside the standard matrix.
