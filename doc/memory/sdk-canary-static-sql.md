# Static SDK matrix with persisted PostgreSQL evidence

[Actions run 52462119529, job 162293267637](https://github.com/auenkr/temporal-rs/actions/runs/52462119529/job/162293267637)
passed at `17703eb963fe69866d74c29ef0b0b3a877d8c4f7`.
[Artifact 18119334100](https://github.com/auenkr/temporal-rs/actions/runs/52462119529/artifacts/18119334100)
is named `temporal-sdk-canary` and has seven-day retention.

On base `a35b44979`, take `96402bca4` once for the independent checker,
then `09f20782a` for the manual-only workflow. Omit the temporary trigger
`17703eb96` and its removal `67c04621f`. The latter restored the exact
tree of `09f20782a`. No server source changed.

All 16 combinations passed both checks. Letters denote Frontend, History,
Matching and system Worker in order, with g for Go and r for Rust.

| Frontend + History | Matching + Worker gg | gr | rg | rr |
|---|---|---|---|---|
| gg | gggg | gggr | ggrg | ggrr |
| gr | grgg | grgr | grrg | grrr |
| rg | rggg | rggr | rgrg | rgrr |
| rr | rrgg | rrgr | rrrg | rrrr |

The original SDK comparison recorded 48 rounds, 144 distinct closed
runs and 224 negative controls. After launchers exited, the separate
read-only checker compared each arm's SDK ledger to its own execution
and visibility databases. Each arm verified nine executions, six current
pointers, nine decoded histories and nine visibility rows, then rejected
15 in-memory mutations. Totals were 144 executions, 96 pointers, 144
histories, 144 visibility rows and 240 SQL rejection controls.

Read `summary.txt` for SDK outcomes, `sql-summary.txt` for the 16 SQL
markers and `<arm>/sql-check.txt` for counts and named rejections.
The artifact retains comparisons and SDK evidence, not database dumps.
The two databases have independent read-only snapshots. This exercise
covers fixed service assignments on disposable PostgreSQL, with no
mid-run replacement, rollback, crash or cross-database atomicity claim.
