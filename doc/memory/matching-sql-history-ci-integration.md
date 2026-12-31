# Matching, SQL, History and CI integration

Branch `wip/dec31-combined-68ab2e943` starts at main `68ab2e9431690a17d0a035f75206b538cf5a560c`. Patch-equivalence checks excluded changes already on main. Each remaining range became one commit.

| Area | Source range | Integrated commit |
| --- | --- | --- |
| [Matching recovery](matching-redirect-sigkill.md) | 554fb83fc..645518059 | 966b01422 |
| [SQL visibility](sql-visibility-production-chasm.md) | 55cf13e39..db151bd29 | af8ba4e7b |
| [History updates](history-accepted-update-failover.md) | 51f6c22af^..8feffb69c | af9431a53 |
| [CI build reuse](matching-shared-backlog-build.md) | 250c745f5^..a0bd0dc4d | 1cb9661ce |

The Persistence workflow conflict joined the new SQL selectors with the shared store producer. The suite guard retains every selector. MySQL-only and PostgreSQL-only selections skip the shared producer. Multi-store consumers verify the downloaded server digest and retain their locked build fallback. Compose must report successful readiness before tests.

[Preflight 52955524924](https://github.com/auenkr/temporal-rs/actions/runs/52955524924) checked out 1cb9661ce from a separate workflow branch. Actions formatted visibility_business_ids.go and visibility_chasm_manager_test.go. Rust formatting and locked workspace Clippy for all targets with warnings denied passed. The applied Go patch yielded `e1cbb7b8d6e14d7cff7dab5ce6412c15c47af392` with the runner's exact tree `ffe9b63495d64922cfdda7c89974576fc0d6b14a`.

[Full CI 52956360825](https://github.com/auenkr/temporal-rs/actions/runs/52956360825) was the sole CI dispatch for this SHA at verification. Attempt one passed in 27m13s. Workspace checks, both builds and all eight lanes passed. The affected selector skipped as intended for full dispatch. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/52956360825/job/163970276322) read eight attempt-one artifacts and confirmed 23 reports with 22 passing scenarios each. Those artifacts and bin-go and bin-rust were nonempty, unexpired and associated with the tested SHA.

The standard matrix covers its own scenarios. Focused recovery, SQL and History cases and standalone CI fallback experiments have separate evidence in the source notes. Full CI did not rerun those specialized workflows.
