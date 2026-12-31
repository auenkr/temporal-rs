# Partial startup and cross-service integration

Branch `wip/combined-b9de5c6df` starts from origin/main `b9de5c6dfd0f1aa696134ac51c0ecbb31b9f06a8`.
The tested commit is `f763941c200dec367e81a599d06fc4b51d4eeeb5`, tree `460f81c4934f4aa89b78362c96e80fde61d945f3`.
Keep this evidence on a separate branch for exact-SHA CI reuse.

Each source base was checked as an ancestor of the listed tip before applying
the incremental diff. The [previous integration](combined-startup-continuity-integration.md)
records the earlier squashed ranges. Matching forked from 5db38985f independently
of the receipt changes already on main. All twelve requested tips are included.
No newer branch work or unrelated branch histories were merged.

| Scope | Range | Integration |
| --- | --- | --- |
| Startup and previous evidence | b9de5c6df..59e8213f7 | 8d9f39290 |
| SQL | b9de5c6df..bac1bc2a6 | 52eed8903 |
| Matching | 5db38985f..7c2bf2fa7 | 2d4d83b7d |
| Archival | b9de5c6df..8b3080f4e | 20587fd92 |
| Reverse History | b9de5c6df..d4ea4755b | 41642e4c7 |
| Frontend | b48b96bcf..b584aa914 | 7b024d840 |
| Retry readiness | a1b3fc1f5..b4510139c | 4fc8502c5 |
| Scheduler | 24849906f..b3920007e | 1ec062591 |
| Worker controller | cccad15dd..435d4e4d9 | 5ad5d2d9c |
| Worker migration | b9de5c6df..8233a16b6 | cb7fbb41a |
| Batch | b9de5c6df..559e1e84f | e1538764d |
| Elasticsearch | b9de5c6df..77d1fe76c | db0b60397 |

Scheduler conflicts arose from previous formatting. Kept main's workflow ID
policy handling, the gated grant recovery, ownership recheck and run ID validation.
Worker migration retains the scoped target opt-in and sharded queue check.
The Elasticsearch write adapter requires explicit construction. Production
factory selection, CI matrix, cache actions and reuse scripts remain unchanged.

[Initial preflight](https://github.com/auenkr/temporal-rs/actions/runs/53040590006)
found formatting drift and a collapsible nested Worker guard. The final commit
applies the runner patch and combines both guard conditions. [Exact checkout
preflight](https://github.com/auenkr/temporal-rs/actions/runs/53041472032)
passed Go harness formatting, vet and tests, Rust workspace formatting and
locked workspace all-target Clippy with warnings denied.

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53042285114)
passed on attempt one, the only CI run for this SHA at verification. The
affected selector skipped as expected for full dispatch. Workspace checks,
both builds and all eight lanes passed. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53042285114/job/164253610424)
reported 23 comparisons with 22 passing scenarios each, including isolated
Worker combinations. Both binary artifacts and eight attempt-one lane artifacts
were nonempty, unexpired and tied to the tested commit. Focused opt-in cases
retain their source evidence and were not repeated by the standard matrix.
