# Closed-root History reuse and pending schedule handover

Candidate e93442e1fe5eef94d849dc2f310c7e36754d16d4 on
wip/dec30-snapshot-schedule-d8c697409 starts at d8c697409 above main
386ed0086. Both ranges descend from their named bases. The seven files
from 140add6b5..c26905f8d and four files from 7d442ed9a..789f81cbf had
matching input blobs on this checkout and matched the source tips after
application. No conflict resolution was required. Only the manual History
probe changed under .github. The cache actions and attempt-aware result
selection are unchanged.

## Focused evidence

[History notes](history-tiered-replication-ack.md) cover
[terminated roots](https://github.com/auenkr/temporal-rs/actions/runs/52773906972)
and [completed and failed roots](https://github.com/auenkr/temporal-rs/actions/runs/52775863467).
The independent root must come from the active source at the same version,
with a strictly newer clock. A prior successor, parent, reset base or
transition history excludes this path. UpdateCurrent checks the prior run
and version. The stale snapshot mismatch was injected through the RPC.
These tests do not establish stream retry or DLQ behavior.

[Schedule notes](schedule-selected-handover.md) record the
[open-slot comparison](https://github.com/auenkr/temporal-rs/actions/runs/52763456656).
The instrumented manual import admits an attempt-1 leader with fresh
arrivals. The three handovers retained index 2, counted two skips and
completed two ordered executions. Production admission remains unchanged.

## Combined Actions run

The CI API listed zero matching runs before one full=true dispatch of
[52778649517](https://github.com/auenkr/temporal-rs/actions/runs/52778649517).
The standard matrix does not repeat the separate snapshot replacement
probes or enable the manual scheduler fixture.

Attempt 1 passed in 29m12s including queue time, 15:16:01–15:45:13 UTC
on 2026-12-30. Twelve jobs passed. Only the affected selector was skipped
by design. [Workspace checks](https://github.com/auenkr/temporal-rs/actions/runs/52778649517/job/163361572973)
passed formatting, Clippy, all-target build, tests, Go harness and cross-language
checks. Logs confirm five sender guards, four receiver tests and 9,893
matching protobuf messages.

[Final verification](https://github.com/auenkr/temporal-rs/actions/runs/52778649517/job/163379555395)
selected eight attempt-1 directories and checked 23 reports, each with
the same 22 passing scenarios, across 16 service combinations. All ten
artifacts were associated with the candidate and unexpired at review.

| Job | Job ID | Seconds | Artifact ID |
| --- | --- | ---: | --- |
| check | 163361572973 | 605 | none |
| Build Rust | 163361573551 | 666 | 18253697410 |
| Build Go | 163361573964 | 127 | 18253405784 |
| rust_frontend_matching | 163369428640 | 554 | 18253563346 |
| rust_frontend_history | 163369428670 | 576 | 18254133974 |
| rust_history_matching | 163369428722 | 553 | 18253344835 |
| baseline | 163369428738 | 396 | 18254366212 |
| rust_frontend | 163369428761 | 561 | 18254172591 |
| rust_history | 163369428777 | 568 | 18254772320 |
| rust_matching | 163369428778 | 562 | 18254616305 |
| rust_together | 163369428781 | 596 | 18254482309 |
| All combinations passed | 163379555395 | 12 | none |
