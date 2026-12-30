# History backfill and Matching rollover integration

Candidate e522713ef761e882b1cb32d13f392501d88a039d on
wip/dec30-history-rollover-c02b9d159 starts at c02b9d159, the evidence
commit above main e93442e1f. Both ranges descend from their named bases.
All eight files from c26905f8d..969f35ba5 match the History tip.
The fixture and notes from 1caf911ad..84a2e5425 match the Matching tip.
The restore workflow already had startup-overlap. Applying only the seven
new lines preserved its selector, visibility barrier and source checks.
Rollover defaults off and requires matching-replace-paired. The two History
workflows retain their default matrices. Shared caches, full CI and the
attempt-aware verifier did not change.

## Earlier focused evidence

- [Closed-root reuse](history-tiered-replication-ack.md) covers
  [canceled and timed-out roots](https://github.com/auenkr/temporal-rs/actions/runs/52778223295)
  in both standby replacement directions. The same-version and clock
  checks still apply. Linked timeout successors remain excluded.
- [Failed chain tails](history-state-failed-tail.md) records
  [both two-run and all six three-run orders](https://github.com/auenkr/temporal-rs/actions/runs/52782781583).
  Workflow-initiated Continue-As-New may end in a terminal failure.
  A retry-initiated failed tail remains unsupported.
- [Matching rollover](matching-restore-rollover.md) records
  [four paired arms](https://github.com/auenkr/temporal-rs/actions/runs/52735421758)
  with 256 fresh tasks on four partitions. The second restart kept the
  successor implementation. This fixture covers sequential V1 owners.

## Combined Actions run

The CI API returned zero matching runs before one full=true dispatch of
[52784624420](https://github.com/auenkr/temporal-rs/actions/runs/52784624420).
The standard matrix does not repeat the three focused workflows above.

Attempt 1 passed in 26m51s including queue time, 15:49:00–16:15:51 UTC
on 2026-12-30. All twelve required jobs passed. The full route skipped
only affected. [Workspace checks](https://github.com/auenkr/temporal-rs/actions/runs/52784624420/job/163382059096)
passed formatting, Clippy, build, tests and Go comparisons. Logs confirm
delayed_failed_tail_requires_workflow_initiator, three existing remote
snapshot guard tests and the receiver identity test passed. The protobuf
comparison matched 9,893 messages.

[Final verification](https://github.com/auenkr/temporal-rs/actions/runs/52784624420/job/163398621032)
selected eight distinct attempt-1 directories. All 23 reports passed the
same 22 scenarios across 16 service combinations. The ten artifacts were
unexpired and associated with the candidate SHA at review.

| Job | Job ID | Seconds | Artifact ID |
| --- | --- | ---: | --- |
| check | 163382059096 | 697 | none |
| Build Rust | 163382059551 | 856 | 18256945145 |
| Build Go | 163382059928 | 127 | 18255552531 |
| rust_frontend | 163392184556 | 571 | 18256252647 |
| rust_frontend_history | 163392184559 | 556 | 18256222660 |
| rust_frontend_matching | 163392184601 | 575 | 18256339805 |
| rust_history | 163392184699 | 547 | 18256487044 |
| rust_together | 163392184715 | 607 | 18256292589 |
| rust_history_matching | 163392184737 | 583 | 18256078981 |
| baseline | 163392184766 | 403 | 18257181717 |
| rust_matching | 163392184773 | 574 | 18257930156 |
| All combinations passed | 163398621032 | 12 | none |
