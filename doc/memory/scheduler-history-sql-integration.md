# Scheduler, History and SQL integration

`wip/dec31-combined-c538e28b6` starts from main `c538e28b6` and includes
[previous evidence](combined-services-query-sql-integration.md) at `12aa2525b`.
The following ranges were cherry-picked in order.

* [Scheduler delivery](schedule-selected-handover.md) `58f3204b4..bc8de320b`
* [History backfill](history-state-closed-updates.md) `c7aba7d42..8d08ee69d`
* [SQL queue rollback](postgres-queue-ack.md) and [visibility](sql-visibility-write-order.md) `d570c84a7..55cf13e39`

The scenario lists in evals.yml and production-matrix.sh conflicted.
The resolution kept main's entries and added retry, lost acknowledgment,
terminal and repeated delivery cases. Receiver overlays use instrumented
builds. Standard builds keep the shared actions. Production activation
guards and cache definitions are unchanged.

[Preflight 52944730392](https://github.com/auenkr/temporal-rs/actions/runs/52944730392)
checked out `798044f96` from a separate workflow branch. Go formatting
aligned CloseTime in visibility_write_order_test.go. Rust formatting,
locked workspace Clippy for all targets with warnings denied and the
History eval-scheduler-chain feature check passed. Applying the runner
change produced `68ab2e9431690a17d0a035f75206b538cf5a560c` with the same
tree as preflight, `65acea178c1d1414ef52938c18eb097de76c516f`.

[Full CI 52945601496](https://github.com/auenkr/temporal-rs/actions/runs/52945601496)
was the only CI run for this SHA at verification. Attempt one passed
in 26m34s, including workspace checks, both builds and all eight lanes.
The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/52945601496/job/163934589324)
confirmed 23 reports with 22 passing scenarios each. The eight attempt-one
evaluation artifacts, bin-go and bin-rust were nonempty, unexpired and
associated with the tested SHA. The standard matrix covers its own
scenario set. The linked notes document separate focused checks.
