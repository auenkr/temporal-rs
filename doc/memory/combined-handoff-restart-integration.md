# Batch 17 integration evidence

Batch 17 was promoted on 2027-01-02 by a normal fast-forward of main from `0172717ce4c1ad338dd45c739a0288d63419e658` (batch 16). Its branch `wip/combined-0172717ce` and main are `b30c85025f76c244d0481cfb34bd6f2cc56eaa74`, tree `a562c8c2fef571d456ddb83c2ff5d79e74a08264`, Go `6f1263af4e13f70502187053004d4680d582e043`. This note is outside the candidate.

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

All 128 ignored executions in CI are accounted for and passed on this candidate, on attempt one. They are 126 distinct tests. `seed_batch_replay` and `seed_processor_replay` are counted twice because CI lists them in two invocations. [ignored-tests.tsv](ignored-tests.tsv) has the run for each test and the reason it is ignored. Plain `cargo test` still cannot run them: they need Go-generated input, a Go process or a disposable service.

| `rerun` | Executions | How they ran on `b30c85025` |
| --- | --- | --- |
| `ci` | 2 | A separate step of the CI run above. |
| `dispatch` | 88 | 30 dispatches of workflows that are on main, run directly on the candidate commit. |
| `driver ignored-callers.yml` | 37 | [Caller](https://github.com/auenkr/temporal-rs/actions/runs/53211203920) for the four files that only have `workflow_call`. This includes `migration_catchup` `paired`, which `m7-worker-consolidated.yml` could also have run. |
| `driver live-markers.yml` | 1 | [Three-cluster `live_markers`](https://github.com/auenkr/temporal-rs/actions/runs/53211203916), recovered from `worker-global-live.yml` at `8f5e14f9f`. |

* Both drivers are on `wip/ignored-b30c85025` at `d4df54d6a6ac01e19cecdb6f603e861556b0cb9e`, not in the candidate. Every checkout is pinned to the candidate. Test code and assertions are unchanged. The old marker driver pinned History to `46aa3849a`; it now uses the candidate's.
* `live_markers` passed with Rust History on standby only and on both active and standby. Each placement had 16 progress lines, 8 canceled handovers, and 4 marker successes each from Rust and Go. The recorded format patches are empty.
* Three tests are child processes, so their parent's pass is the evidence. `interop::node` is driven by `TestBacklogInterop` on SQLite, MySQL and PostgreSQL. `ledger_pending_targets` is driven by `ledger.py`, 32 owner and crash-window cases. `produce_lookup_history` is a worker that `TestLookupReplay` kills when done, so it never prints its own result. The parent checks its history and calls.
* With `--nocapture`, some tests print between their name and `ok`. Those were confirmed by the `N passed; 0 failed` line of their binary.
* These inputs are needed: `worker-batch-swap` `standard_worker=true`; `deployment-provision-live` once with `controller_actions=true` and once with `resize_bounds=true`; `persistence` `reset_fences` once each with `sql_stale` (with `chasm_business_ids=true`), `mysql_continue`, `postgres_creation` and `sql_rollback`; `worker-lookup-replay` `rust_producer=true`.
* `persistence.yml` cancels an older run on the same ref. The other three runs used temporary refs at the same commit.
* The 36 tests behind `workflow_call`, and `live_markers`, still have no caller on main. The next batch needs the driver branch again, or a manual caller on main.

## Artifact verification

All 27 archives of the passing runs (ten CI, 15 regression and preflight, two scheduler) are unexpired and match the SHA-256 digests GitHub reports. They were hashed as a stream. The four transition archives and the failed scheduler run's Go to Rust archive were also extracted.

All 73 executed job logs of those runs (12 CI, 59 regression and preflight, two scheduler) record the full candidate SHA. None contains a failed test, panic or Actions error.

The 32 ignored-test runs have 64 executed jobs, all successful, without a failed test, panic or Actions error in their logs. All but one log records the full candidate SHA. The exception is the Worker compatibility `sdk` job, whose log only has its final result step. Its run is on the candidate commit. Their 28 artifacts are unexpired and match GitHub's SHA-256 digests.

## Remaining limits

* Scheduler grants remain behind `eval-scheduler-chain`. The mTLS case covers PostgreSQL and two outcome directions, one iteration each.
* `scheduler_claim_owner_tls` only works with `iterations=1`, but the workflow defaults to 10.
* Cassandra, handoff and drain checks used disposable fixtures with sequential owners. They do not certify concurrent owners or separate failure domains.
