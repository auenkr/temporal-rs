# Timeout roots, retry delivery order and controller polling

Candidate 3d0ee012d5f8be72c8ff9fae1a49d9ef63b1d6fe on
wip/dec30-roots-poll-c2e375771 starts at c2e375771 above main 3d56c2793.
Both ranges descend from their named bases. The six History files from
c48b8f472..776502a5b match the source tip except for the retained removal
of the redundant timeout test default update. All five controller files
match cd8ed66e0..b309c60f1 at the tip. Only history-state-backfill and
deployment-provision-live changed under .github. Prior selectors, shared
caches, attempt selection and production startup restrictions remain.

## Focused evidence and scope

- [Timeout orders](history-state-timeout-orders.md) records the 22 remaining
  four-run orders. [Timeout roots](history-state-timeout-roots.md) records
  [52795994566](https://github.com/auenkr/temporal-rs/actions/runs/52795994566)
  with both receivers and all 24 four-run orders. Only snapshot backfill
  permits the guarded missing intermediate. HistoryV2 retains strict ancestry.
  Execution deadline expiration, cron and started tasks remain outside scope.
- [Controller poll](worker-deployment-bounds-poll.md) records
  [52735427797](https://github.com/auenkr/temporal-rs/actions/runs/52735427797).
  Go and mixed peers used the same binaries and observed plans 3, 2, 4, 3
  across four polls. Use bounds_poll alone for the paired simulated provider.
- [Execution scanner policy](worker-execution-retention-proposals.md)
  was already integrated at a7293b64c. All five paths of a16b5b637..ebab89c0e
  still matched ebab89c0e, including the evidence for 52735768874.
  [Live History age policy](worker-history-live-age.md) was also present
  with later scanner changes. No older scanner files were reapplied.

## Combined Actions verification

The CI API returned zero matches for the candidate before one full=true
dispatch of [52799727452](https://github.com/auenkr/temporal-rs/actions/runs/52799727452).
The standard matrix does not repeat the standalone comparisons above.

Attempt 1 passed in 23m18s from 17:12:17 to 17:35:35 UTC on 2026-12-30.
Twelve jobs passed. Only affected was skipped by the full route.
[Workspace checks](https://github.com/auenkr/temporal-rs/actions/runs/52799727452/job/163433840963)
passed formatting, strict Clippy, build, tests and Go comparisons. Logs
confirm all eight remote snapshot tests, both execution scanner guards,
the controller external-provider rejection test and 9,893 matching protobuf
messages. The workspace ignored pinned_bounds and resize_bounds because
they require external Go vectors. [Focused producer 163215209463](https://github.com/auenkr/temporal-rs/actions/runs/52735427797/job/163215209463)
explicitly ran and passed resize_bounds with the rate vectors.

[Final verification](https://github.com/auenkr/temporal-rs/actions/runs/52799727452/job/163447812808)
selected all eight attempt-1 directories. All 23 reports passed the same
22 scenarios across 16 service combinations. All ten artifacts belonged
to the tested revision and were unexpired at review.

| Job | Job ID | Seconds | Artifact ID |
| --- | --- | ---: | --- |
| check | 163433840963 | 767 | none |
| Build Rust | 163433841802 | 722 | 18261719392 |
| Build Go | 163433841826 | 151 | 18261891913 |
| rust_frontend_matching | 163441874040 | 581 | 18263230761 |
| baseline | 163441874072 | 410 | 18261838483 |
| rust_matching | 163441874138 | 577 | 18262017983 |
| rust_history | 163441874155 | 530 | 18262253006 |
| rust_together | 163441874179 | 524 | 18261603570 |
| rust_frontend | 163441874240 | 576 | 18262982418 |
| rust_history_matching | 163441874333 | 579 | 18262357869 |
| rust_frontend_history | 163441874354 | 589 | 18262243344 |
| All combinations passed | 163447812808 | 15 | none |
