# Retry, visibility and Worker integration

The tested branch `wip/combined-f763941c2` starts at main
`f763941c200dec367e81a599d06fc4b51d4eeeb5`. The tested commit is
`18702fd170ef96ef761c3c7bff769c143e7f152a`, tree
`adc146128047a51ab9e943db493e4099d595d81e`. Commit 4c843f122 carries the
[previous integration evidence](combined-partial-start-integration.md).

Each left endpoint was verified as an ancestor of the right endpoint before
applying the incremental diff. All requested tips are included. Frontend
2431a8cbb is an ancestor of be0750d0d and was included once. No later tips,
unrelated histories or temporary preflight workflows were brought into the branch.

| Scope | Source range | Integrated commit |
| --- | --- | --- |
| Frontend | b584aa914..be0750d0d | 0939ef2f1 |
| SQL | bac1bc2a6..69d66fdf2 | 48b11f445 |
| Elasticsearch | 77d1fe76c..29cf46840 | 02e24ffca |
| Archival | 8b3080f4e..e97b8f9e8 | 521639cf3 |
| History cursors | d4ea4755b..59863e132 | 12755e48b |
| History retry readiness | b4510139c..e7ee9862d | 45da221e4 |
| Matching | 7c2bf2fa7..4312c8e0b | 9f85cf03d |
| Batch | 559e1e84f..ac5323a9b | eb43a93aa |
| Migration | 8233a16b6..2a226432f | 27e8f22c5 |
| Deployment | 435d4e4d9..80d843b9e | 389ff6909 |

SQL stale-write test conflicts retained the new outcome checks. Migration
registration keeps both optional providers behind the sharded queue check.
Seed startup still requires the isolated PostgreSQL database and matching
namespace selectors. Archival deduplication remains off by default. Matching
telemetry remains opt-in. CI matrix and reuse scripts are unchanged.

[Initial preflight](https://github.com/auenkr/temporal-rs/actions/runs/53045891843)
found formatting differences in six files and a nested JSON fallback guard.
The final commit applies the runner patch and keeps normalization conditional
on failed strict decoding of workflow execution state. [Exact checkout preflight](https://github.com/auenkr/temporal-rs/actions/runs/53046692283)
passed Go harness formatting, vet and tests, Rust workspace formatting and
locked all-target workspace Clippy with warnings denied.

[Combined CI](https://github.com/auenkr/temporal-rs/actions/runs/53047513946)
passed on attempt one, the only CI run for this SHA at verification. Both builds,
workspace checks and all eight lanes passed. Full dispatch skipped the affected
selector as expected. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53047513946/job/164270724138)
reported 23 reports of 22 passing scenarios each. Both binaries and the eight
attempt-one lane artifacts were nonempty, unexpired and matched the exact SHA.
The standard matrix does not repeat every focused opt-in experiment.
