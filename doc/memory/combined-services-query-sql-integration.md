# Combined service and SQL integration

The integration branch `wip/dec31-combined-b94b88295` starts at
`b94b88295`. It includes [prior evidence](updates-scheduler-integration.md)
via `ec681db9e` in the History ancestry. The included revisions are:

| Area | Source | Focused results |
| --- | --- | --- |
| History | through `c7aba7d42` | [Split update batches](history-state-closed-updates.md) |
| Frontend | through `c73fdb49e` | [Query cancellation and late replies](frontend-query-peer-cancellation.md) |
| SQL | through `d570c84a7` | [Queue acknowledgments](postgres-queue-ack.md) |
| Matching | through `554fb83fc` | [Pending cross-language handoff](matching-cross-rollover.md) |
| Scheduler | `aa26238a5..58f3204b4` | [Registration replay and namespace rejection](schedule-selected-handover.md) |

The patches applied without manual conflict resolution. The combined
changes leave the newer sticky assignment guard, scheduler activation
conditions and shared build cache configuration intact.

[Preflight 52934739355](https://github.com/auenkr/temporal-rs/actions/runs/52934739355)
checked out `19e040f79`, formatted Go and Rust, checked formatting, ran
locked workspace Clippy for all targets with warnings denied, and checked
History with `eval-scheduler-chain`. The only formatting changes aligned
two fields in the scheduler replay request. Applying the runner patch
produced `c538e28b6d87e31c846f44baf5d1672d462e477e` with Git tree
`1a761062803d122c7beca6193223f0a2378e6f54`, identical to preflight.

The CI API returned zero runs for this SHA before dispatch and one
after completion. [Full CI 52935554730](https://github.com/auenkr/temporal-rs/actions/runs/52935554730)
passed on attempt one in 20m53s. Workspace checks, both release builds
and all eight lanes succeeded. The [report verifier](https://github.com/auenkr/temporal-rs/actions/runs/52935554730/job/163898487281)
selected attempt one for every lane and confirmed 22 scenarios in
each of 23 passing reports with the expected service selections and
commit. All eight evaluation artifacts plus bin-go and bin-rust were
nonempty, unexpired and associated with the tested SHA at verification.

The full matrix covers its standard scenario set. The linked focused
results describe the additional cases and limitations for each area.
This evidence lives on a separate branch from the tested commit.
