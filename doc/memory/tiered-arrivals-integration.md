# Tiered History sender and selected schedule arrivals

Candidate 5b06699fecf32d2e8c3764aba2686c800a87bdca on
wip/dec30-tiered-arrivals-34d49c90e starts at 34d49c90e, the evidence
commit above main 107c1c963 at integration time.

Applied 2fa92f726..8b92ced7e and 264a05028..7d442ed9a as net changes.
Both ranges descend from their specified bases. All nine History files
and five scheduler files match their source tips. The scheduler dispatcher
in evals/cmd/evals/main.go already differed from the source base. Applying
only the scheduler_buffer_one hunk preserves the four History activity
selectors and the current scheduler_update_handoff selection. The only
workflow change is the manual History tiered probe. Shared cache actions,
attempt-specific artifacts, verifier and full CI selectors are unchanged.

## Focused evidence from the source branches

- [History](history-tiered-replication-ack.md) covers warm and cold replay,
  [duplicate ACKs across swaps](https://github.com/auenkr/temporal-rs/actions/runs/52759088826)
  and [mapped closed states](https://github.com/auenkr/temporal-rs/actions/runs/52763441459).
  Cached version tips require matching evidence for a single batch. The
  added snapshot path requires forced LOW workflow state in a tiered stream.
  The unequal-shard comparison used a Go standby with an already closed
  replica. It does not establish missing-state recovery or isolated ACKs.
- [Schedule](schedule-selected-handover.md) records
  [52752289625](https://github.com/auenkr/temporal-rs/actions/runs/52752289625).
  The eval-scheduler-chain fixture accepts fresh arrivals behind the selected
  leader and deferred waiter. The three candidate handovers each kept the
  waiter, skipped both arrivals and completed two executions in order.

## Combined verification

The CI workflow API listed zero runs for this SHA before one full=true
dispatch of [52768800829](https://github.com/auenkr/temporal-rs/actions/runs/52768800829).
This run checks the standard matrix. It does not repeat the separate
manual tiered probe or the feature-gated scheduler comparison.

The single full run on 5b06699fe ended in **failure** after 25m38s
(14:20:57–14:46:35 UTC, 2026-12-30). The only failing step was
Formatting in [check](https://github.com/auenkr/temporal-rs/actions/runs/52768800829/job/163327968440).
Clippy, the all-target build, workspace tests, Go harness, namespace
cleanup and protobuf checks passed. Logs confirm all five History sender
guard tests and 9,893 matching protobuf messages. Both builds, all eight
lanes and the [attempt-aware verifier](https://github.com/auenkr/temporal-rs/actions/runs/52768800829/job/163343338467)
passed. The verifier checked 23 reports with 22 scenarios each across all
16 service combinations. The full selector skipped affected as expected.

Commit b6a7dc8a2d30ca42f52dde2ca9dec9f73191a8c2 applies the runner's
only requested line wrap in scheduler/migration.rs. No expression changed.
[Formatting proof 52771674879](https://github.com/auenkr/temporal-rs/actions/runs/52771674879/job/163337751204)
on 0cbb992d0 used that source tree plus a disposable push workflow.
The same cargo fmt --all --check passed in a 28-second job. The workflow
was removed afterward. Full CI was not dispatched a second time.

| Job | Job ID | Seconds | Artifact ID |
| --- | --- | ---: | --- |
| check (formatting failed) | 163327968440 | 758 | none |
| Build Go | 163327968927 | 151 | 18248332442 |
| Build Rust | 163327968946 | 680 | 18249288517 |
| rust_history | 163335882171 | 559 | 18250665652 |
| rust_matching | 163335882202 | 582 | 18250422323 |
| rust_together | 163335882218 | 521 | 18251070045 |
| rust_history_matching | 163335882234 | 545 | 18249328443 |
| rust_frontend_matching | 163335882260 | 577 | 18250775379 |
| baseline | 163335882310 | 395 | 18248679091 |
| rust_frontend_history | 163335882326 | 556 | 18249537758 |
| rust_frontend | 163335882348 | 597 | 18250041620 |
| All combinations passed | 163343338467 | 9 | none |
