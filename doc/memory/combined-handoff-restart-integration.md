# Batch 17 integration evidence

Batch 16 was promoted: `origin/main` is `0172717ce4c1ad338dd45c739a0288d63419e658`. Batch 17 branch `wip/combined-0172717ce` is `b30c85025f76c244d0481cfb34bd6f2cc56eaa74`, tree `a562c8c2fef571d456ddb83c2ff5d79e74a08264`, Go `6f1263af4e13f70502187053004d4680d582e043`. It is a fast-forward of main. This note is outside the candidate.

## Integration boundaries

* Cassandra `6ecdf529b..166196ea3`, visibility `c2b4b41b2..249d2f078` (includes concurrent first startup `3228c4511`), planned Matching handoff `bbe1c0e72..ca214427e`. Each is one squashed commit without source ancestry.
* Scheduler `c54b7b9fd` was already in batch 16, so it adds nothing here.
* The changes match the sources line by line, except for source-branch push triggers. They were dropped. Manual triggers and defaults are unchanged.
* `b30c85025` only refreshes line numbers in `core-parity/rpc.tsv`. The [first preflight](https://github.com/auenkr/temporal-rs/actions/runs/53196979228), on parent `dea54b23b`, failed on that comparison alone.

## Comparisons on the candidate

All runs below passed on attempt one. New workflows that are not on main ran from drivers with every checkout pinned to the candidate (`91d27f7dc` for preflight, `a41f6064a` for the others marked "driver").

* [Preflight](https://github.com/auenkr/temporal-rs/actions/runs/53197392056) (driver): formatting, strict workspace Clippy, and the role, RPC and CHASM inventories.
* [Planned handoffs and drains](https://github.com/auenkr/temporal-rs/actions/runs/53197451997) (driver). 12 handoff jobs: PostgreSQL and MySQL, control, Go and Rust Matching, with Go and with Rust History. Each verified a lost reply, with the duplicate and the stale replay isolated. Six drain jobs each verified 33 deadline runs and three active drains, none left over.
* [Visibility](https://github.com/auenkr/temporal-rs/actions/runs/53197451303): live comparison, five check jobs and the `public`, `registration`, `inflight` and `bootstrap` transitions.
* Concurrent first startup is the `bootstrap` group. Two servers started on an empty database. Rust as the second server continued after Go and after Rust. Go as the second server exited in both pairings, as upstream does, and needed a restart. This is a deliberate difference from Go. Each pairing ran once.
* [Cassandra restart after quorum loss](https://github.com/auenkr/temporal-rs/actions/runs/53197452049) (driver): Go and Rust survivors, each with a Go and a Rust replacement History, with the old History listed and unlisted. All eight passed. A replacement that started from stale heartbeats served after 1.4 to 21.5 s if the old History was listed. If it was unlisted, it did not serve within 80 s and had to be started again, after which it served in about one second. Go and Rust behave the same and the test expects it. With fresh heartbeats it served in all eight.
* [Cassandra prepared statements](https://github.com/auenkr/temporal-rs/actions/runs/53197452029) (driver): reuse, schema changes, changed IDs, cut connections and a node restart. With 2 ms of network delay the p50 of a create fell from 10.05 to 2.90 ms (Go 3.94). One runner, so not a benchmark.
* Cassandra [startup](https://github.com/auenkr/temporal-rs/actions/runs/53197454401), [metadata](https://github.com/auenkr/temporal-rs/actions/runs/53197464796), [one node](https://github.com/auenkr/temporal-rs/actions/runs/53197612881), [three nodes](https://github.com/auenkr/temporal-rs/actions/runs/53197471542), [replicas lost in flight](https://github.com/auenkr/temporal-rs/actions/runs/53197474674), [Matching stores](https://github.com/auenkr/temporal-rs/actions/runs/53197477996), [fairness](https://github.com/auenkr/temporal-rs/actions/runs/53197481107) and [transport](https://github.com/auenkr/temporal-rs/actions/runs/53197484543).
* [History readiness](https://github.com/auenkr/temporal-rs/actions/runs/53197457652) passed for Go and Rust, with both standby replication smokes.
* [Scheduler owner mTLS](https://github.com/auenkr/temporal-rs/actions/runs/53205681946) passed success Go to Rust and failure Rust to Go on PostgreSQL. Both denied the wrong role and a stale owner, rejected altered grants and completed the target once with its original payload. An [earlier dispatch](https://github.com/auenkr/temporal-rs/actions/runs/53197461650) failed because it left `iterations` at its default of 10. The fixture creates `eval_scheduler_grant` in every iteration, so the second one found the table. In that run too, the first Rust iteration finished in both directions.

[One node](https://github.com/auenkr/temporal-rs/actions/runs/53197468188) also ran a second time by mistake: the first dispatch was late in the run list and was taken for lost. Both passed.

## Full matrix

[CI](https://github.com/auenkr/temporal-rs/actions/runs/53197488117) passed the workspace checks, both builds, baseline and seven Rust combinations. Its unit logs total 2256 passed, 0 failed and 128 ignored. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53197488117/job/164761926616) reported 23 sets of 22 passing scenarios.

## Ignored tests

[ignored-tests.tsv](ignored-tests.tsv) has one row per test, with its last confirmed pass and the reason it is ignored. The 128 executions are 126 distinct tests: `seed_batch_replay` and `seed_processor_replay` are listed by two invocations. The list is identical to batch 16's. All of them need Go-generated input, a Go process or a disposable service, so plain `cargo test` cannot run them.

| `rerun` | Executions | Last pass | Blocker |
| --- | --- | --- | --- |
| `ci` | 2 | This candidate | None. A separate CI step runs them. |
| `dispatch` | 89 | Earlier commits | None. Dispatch the listed workflow with the matching input. |
| `caller-missing` | 36 | Earlier commits | The workflow only has `workflow_call` and nothing dispatchable calls it. |
| `driver-missing` | 1 | `8f5e14f9f` | `live_markers` needs `RUST_MARKER_PROBE` and three clusters. No workflow in the tree sets it. |

* 126 executions have no pass on this candidate. Their evidence is as old as 2026-12-26 and the code has changed since. This is the largest remaining gap.
* A dispatchable caller for the `workflow_call` files, such as `worker-migration-registry.yml`, would unblock most of the 36.
* Some are child processes of a Go test (`interop::node`, `produce_lookup_history`, `ledger_pending_targets`). Their own line may not show up in the log. The parent's pass is the evidence.
* Match tests by binary as well as name. `paired`, `write` and others exist in several. Cargo prints binary names to stderr, which can be out of order with the test lines, so check the ignore reason too.

## Artifact verification

All 27 archives of the passing runs (ten CI, 15 regression and preflight, two scheduler) are unexpired and match the SHA-256 digests GitHub reports. They were hashed as a stream. The four transition archives and the failed scheduler run's Go to Rust archive were also extracted.

All 73 executed job logs of those runs (12 CI, 59 regression and preflight, two scheduler) record the full candidate SHA. None contains a failed test, panic or Actions error.

## Remaining limits

* Scheduler grants remain behind `eval-scheduler-chain`. The mTLS case covers PostgreSQL and two outcome directions, one iteration each.
* `scheduler_claim_owner_tls` only works with `iterations=1`, but the workflow defaults to 10.
* Cassandra, handoff and drain checks used disposable fixtures with sequential owners. They do not certify concurrent owners or separate failure domains.
