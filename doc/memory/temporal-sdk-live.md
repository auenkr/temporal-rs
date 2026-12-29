# Public SDK live replacement and rollback

[Actions 52460489190](https://github.com/auenkr/temporal-rs/actions/runs/52460489190/job/162287940755)
passed at `12b11415c652cffbcdf56ca9be3e5cc23896d417` on `a35b44979`.
[Artifact 18119199553](https://github.com/auenkr/temporal-rs/actions/runs/52460489190/artifacts/18119199553)
has SHA-256 `45a30f179705fb337bab4791a3bc96ab2c1fe05c1bf02c71498771f29b6f72a9`.
Take the follow-up removing the temporary branch trigger as well. Temporal
live SDK rollback is manual-only. The static 16-way workflow stays separate.

One SDK v1.51.0 executable ran an all-Go control and four fresh PostgreSQL
clusters. Go server pin was `6f1263af4e13f70502187053004d4680d582e043`.
The first root waited for a signal during Go to Rust replacement. Its
child and continuation finished on that mix. The second root waited during
Rust to Go rollback. A third round ran after rollback. Each cluster kept
its SDK process, application worker, namespace and databases throughout.

| Selected service | Initial Go PID | Rust PID | Restored Go PID |
| --- | --- | --- | --- |
| Frontend | 23531 | 23708 | 23768 |
| History | 23925 | 24084 | 24211 |
| Matching | 24426 | 24626 | 24703 |
| System Worker | 24895 | 25028 | 25084 |

For every change the other three roles kept their Go PIDs, executable
paths and command lines. Both sides of the handoff showed the same running
workflow and run ID in public visibility, the same waiting query response
and an intact history prefix before signal delivery. Final visibility and
histories matched the all-Go application outcomes. All 45 unique runs
closed (30 completed, 15 continued as new). The 82 rejection checks comprise
14 per cluster plus three per replaced role for reused owner PID, wrong
binary and changed peer.

Evidence under each role's live directory contains before and after open
histories, visibility, queries, release IDs and service manifests. The
SQL checker owner received the database naming convention canary_ROLE
and canary_visibility_ROLE. This run did not execute SQL reconciliation.
It covers graceful SIGTERM while waiting for a signal, with scoped Rust
worker-batch. It does not demonstrate crash recovery, background Worker
ownership, zero downtime, arbitrary mixed peers or mid-activity takeover.
