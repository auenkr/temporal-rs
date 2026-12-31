# Matching, Frontend, History and scoped Worker deployment integration

Branch `wip/dec31-combined-bd4f5375c` starts at main `bd4f5375c598c69162fcb88f69d55793b2a34fd4`. Commit 2533040bf carries the [prior integration evidence](history-matching-scheduler-redelivery-integration.md) from 940b25613. Earlier Matching and History work was already integrated on main.

| Scope | Source range | Integrated commit |
| --- | --- | --- |
| [Matching raw dispatch](matching-raw-dispatch-hosts.md) and query continuations | bbb83a314..ebbd30058 | 605b71b2a |
| [Frontend Nexus headers](frontend-nexus-header-case.md) | 940b25613..a69bb78a6 | 613ede50a |
| [History timer ownership](history-pending-timer-promotion.md) and receiver crashes | 70a044bd9..585fc0cd7 | 47044a92f |
| [Scoped Worker deployment](worker-deployment-ramp-replacement.md) | 043ba104c..f0d820c14 | 158fb1f1a |

Excluded the earlier Worker batch and admission experiments, the registration inventory change, and later work beyond the four source tips. The scoped provider requires a dedicated evals-deployment- namespace, revision 2 and a limit of 1–100 versions. Signal demotion requires scoped drainage. Shared polling stays disabled. The main-branch Go vet pointer fix remains in admin_stream.go. The CI reuse, matrix, Matching, Persistence and Worker compatibility workflows are unchanged.

[Preflight 52980115398](https://github.com/auenkr/temporal-rs/actions/runs/52980115398) checked out `158fb1f1aadd3cce63849f11613ba07f4dbd2f87` from a separate helper branch. Go formatting, vet and tests, Rust workspace formatting and locked all-target workspace Clippy with warnings denied passed. The runner produced no formatting changes and reported tree `cbde4993982ed6036789d2d1c52b9b7dbebbd642`.

[Full CI 52981116305](https://github.com/auenkr/temporal-rs/actions/runs/52981116305) was the sole CI run for the tested SHA at verification. Attempt one passed in 23m47s. Workspace checks, Go and Rust builds, and all eight lanes succeeded. The affected selector skipped as expected for full dispatch. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/52981116305/job/164051743842) read all eight attempt-one evaluation artifacts and confirmed 23 reports with 22 passing scenarios each. These artifacts and bin-go and bin-rust were nonempty, unexpired and associated with the tested SHA.

The standard matrix includes isolated Worker comparisons. Specialized raw forwarding, Nexus header, timer and deployment scenarios have separate focused evidence in the linked source notes.
