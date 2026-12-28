# Consolidated guarded Worker

Branch `wip/m7-worker-consolidated` starts at `485874456`. Merge this candidate as a unit. The first-parent merges retain the owners' histories and shared ancestors. Avoid reapplying the child timeout and header changes, continuation header, timed queries, awaited activity heartbeat or lease reporting.

| Input | Source tip | Integration merge |
| --- | --- | --- |
| Guarded deletion and replacement | 0f8eb33dd | d843aa814 |
| Restore injection | 257897f15 | fb0caba77 |
| Deployment mocks and typed reads | a4e169a66 | 0bbfe2b65 |
| Scanner queues and dry runs | ec263c3b4 | fd6a218b5 |
| Migration providers and queues | 0351d367e | a1e347019 |
| Scoped Worker heartbeat runtime | 9f6e5bfed | 94163c358 |

The two conflicts were in Global and server Worker construction. Global keeps separate optional restore and migration providers. Restore registers before the default queue caller is set. The server passes None on normal startup. Deployment still requires explicit mock injection. Scanner bindings retain their individual gates. Migration fixture injection requires the eval feature and explicit mock setting. The lease group counts the full queue list after optional bindings. Only the four-file runtime change from the migration owner was included. The larger History branches were excluded.

## Combined Actions evidence

[Run 52352405605](https://github.com/auenkr/temporal-rs/actions/runs/52352405605) passed all four jobs on `2b7f5981e981e219dde5134e323dbfca1cbc802a` with Go `6f1263af4e13f70502187053004d4680d582e043`.

- [Registry and server](https://github.com/auenkr/temporal-rs/actions/runs/52352405605/job/161923148432) passed 77 Worker and 42 workflow library tests, two scanner tests and seven server guard tests. The new offline test built two baseline queues and ten distinct queues with migration, all five optional scanners and parent close. Restore and migration rejected each other's scopes. The default reclaim test list excluded the guarded family. Default server check and the combined eval feature build passed.
- [Commands](https://github.com/auenkr/temporal-rs/actions/runs/52352405605/job/161923148869) compared pinned Go mock histories with Rust restore, deployment parent and deployment version fixtures. Seven Rust tests passed. Only the disposable command checkout exposed eager reservation for inspection.
- [Catchup](https://github.com/auenkr/temporal-rs/actions/runs/52352405605/job/161923149094) verified six Go and six Rust migration replays and passed the targeted Clippy check.
- [Replacement](https://github.com/auenkr/temporal-rs/actions/runs/52352405605/job/161923148891) verified graceful handoff from PID 26340 to 26416 during natural backoff. The first task arrived after 60.001974584 seconds. The second attempt returned four synthetic successes and one error, then performed one mock cleanup after visibility cleared. The namespace remained registered.

Three PostgreSQL scanner oracle tests were ignored by the server unit job. The combined run did not repeat the separate migration polling job or perform live restore, deployment, scanning or deletion. No default starts were added. The follow-up retains the runner's rustfmt output for the module order and isolation test and switches the formatting probe to check mode. Those formatting and CI-only changes were not rerun.
