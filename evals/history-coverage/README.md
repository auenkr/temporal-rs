# HistoryService coverage audit

Independent audit of the 79 `temporal.server.api.historyservice.v1.HistoryService` RPCs at the
pinned commit `68ee3ba3cefa0f70068e454047a03b6a1b0c14d7` (Go pin `6f1263af4e13f70502187053004d4680d582e043`).
Scope: Temporal History, Go peers, and the pinned all-Go control. Nothing here runs on a workstation.

## Reproduce

The workflow `.github/workflows/history-coverage-audit.yml` runs on pushes to
`audit/history-coverage-68ee3ba3c` and on `workflow_dispatch`. It:

1. Guards that the checked-out `rust/` and `go/` trees equal the pinned commit.
2. Downloads only the artifacts named in `sources.csv`, by run ID and artifact name.
3. Runs `unittest` on the pure rules, then `history_coverage.py`.
4. Uploads `history-coverage-report` (`coverage.tsv`, `gaps.tsv`, `summary.json`, `report.md`) and writes `report.md` to the step summary.

## Classification

Every verdict comes from the raw call rows. A producer's `inventory.tsv` is only cross-checked. Any disagreement fails the run.

| category | meaning |
| --- | --- |
| `PAIRED_SUCCESS_AND_REJECTION` | Go and Rust return identical (code, message) sets, including `OK`, plus at least one non-OK code, in a direct-harness source. |
| `PAIRED_SUCCESS_ONLY` | Identical sets with `OK` only, or only a peer-trace source. |
| `PAIRED_REJECTION_ONLY` | Identical sets with no `OK`. |
| `UNTESTED` | No structured row for this RPC in any selected source. This is not a claim that no test calls it. Logs are excluded. |
| `DIVERGENT` | Some source has rows on one side only, or differing (code, message) sets. |

Flags: `count-mismatch` means the same keys with different counts. `label-mismatch` (peer sources only) means different workflow labels.

Priority: `P0` is a divergence, or an untested RPC with a production Go caller. `P1` is a partial success or rejection-only RPC with a caller, or any label mismatch. `P2` is an untested RPC without a caller, or a peer-only partial. `P3` is a partial RPC without a caller. `covered` is an exact paired success and rejection seen in a direct source.

The Go caller count is a static approximation. It counts non-test files under `go/` (skipping `api`, `proto`, `mock*`, `gen`, `vendor`, `*.pb.go`) that call a `History*.Method(` receiver, or any `.Method(` inside `client/history`.

## Limits

- Only artifacts listed in `sources.csv` are read. Log-only artifacts and scheduler traces (`SchedulerService`, not a History RPC) are listed as excluded.
- Direct-harness rows and peer rows answer different questions. A method absent from the direct harness can still be exercised through a frontend or matching peer. `UNTESTED` means no structured row in the selected sources.
- Matching a rejection code is not branch coverage. A rejection proves that code was seen, not every error path.
- The Rust handler's `rust_handler` column in the producer inventory reads `override` for all 79 RPCs. This audit computes the real split: 41 explicit impls and 38 `workflow_methods!` macro entries.
