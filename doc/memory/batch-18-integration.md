# Batch 18 integration evidence

Candidate: branch `wip/combined-b30c85025` at `5e5ea49fb3b8c963f22f9fffcfe6baee5c077484`, Go `6f1263af4e13f70502187053004d4680d582e043`. It starts at main `b30c85025f76c244d0481cfb34bd6f2cc56eaa74` (batch 17). It was not promoted when this was written. This note is outside the candidate.

## Integration boundaries

| Commit | Source range | Content |
| --- | --- | --- |
| `d2ca809d7` | `166196ea3..4ff3fc50a` | Cassandra combined processes, lost Matching replies, scoped Worker |
| `428d0d680` | `249d2f078..5ea5b7447` | Bounded Elasticsearch bulks, outages, tombstones |
| `9aa76636f` | `c54b7b9fd..a81ce008c` | Scheduler adoption of Go targets (`af454d562`) and closed targets |
| `ed6629dee` | `ca214427e..5255314c7` | Planned handoffs across History and running activities (evals and docs only) |
| `5e5ea49fb` | none | Integration fixes below |

* Each range starts at a commit that batch 17 or earlier had integrated, and its start is an ancestor of its end. No file is changed by two sources. The commits are squashed, without source ancestry.
* Three scheduler files conflicted with main: `evals.yml`, `evals/cmd/evals/main.go` and `engine/scheduler.rs`. The versions come from `f6788d9aa`, the source's own merge of `0172717ce`.
* The two new Cassandra workflows lost their source-branch push triggers. Manual triggers and defaults are unchanged.
* Scheduler code stays behind `eval-scheduler-chain`, and the scoped Cassandra Worker behind `worker-batch`.
* Two changes do reach ordinary builds: how History retries its client calls, and how the Elasticsearch processor keeps, splits and bounds bulks.

The [first preflight](https://github.com/auenkr/temporal-rs/actions/runs/53225982909), on `ed6629dee`, failed. `5e5ea49fb` fixes:

* `selection_tests` in `services/worker.rs` imported two constants that only exist with `worker-batch`, so ordinary test builds did not compile. It now uses the literal names. The Cassandra branch has its own fix in `7751552d3`; expect a small conflict.
* One Clippy finding in the Elasticsearch processor tests, and one in scheduler code behind `eval-scheduler-chain`. That one was already on main: earlier preflights only ran `cargo check` with the feature. Preflight now runs Clippy with both features.
* Line numbers in `core-parity/rpc.tsv`, copied from the Actions artifact. Nothing else in it changed.

## Comparisons on the candidate

Preflight and all 51 verification runs passed on attempt one. "Driver" means a run from a branch that pins every checkout to the candidate.

* [Preflight](https://github.com/auenkr/temporal-rs/actions/runs/53227936422) (driver `ce9594c9f`).
* [Planned handoffs and drains](https://github.com/auenkr/temporal-rs/actions/runs/53229590463) (driver `f56027abc`): 12 Matching handoffs, 10 sequential History and Matching handoffs, 20 with running activities, six drain jobs with 33 deadline runs each.
* [Cassandra combined processes](https://github.com/auenkr/temporal-rs/actions/runs/53229590511) (driver): five exchanges and four joins. [Ring, lost replies and Worker](https://github.com/auenkr/temporal-rs/actions/runs/53229590483) (driver): all four Go and Rust orders of each.
* [Visibility](https://github.com/auenkr/temporal-rs/actions/runs/53229593599): live comparison, five check jobs and 11 transition groups, including `count`, `bytes`, `refused-400`, `refused-413`, `connections`, `closed` and `tombstone`.
* Scheduler, one iteration each on PostgreSQL: [owner mTLS](https://github.com/auenkr/temporal-rs/actions/runs/53229599059), [adoption of a Go target](https://github.com/auenkr/temporal-rs/actions/runs/53229598882) and [closed targets](https://github.com/auenkr/temporal-rs/actions/runs/53229599055).
* Cassandra [startup](https://github.com/auenkr/temporal-rs/actions/runs/53229593580), [restart](https://github.com/auenkr/temporal-rs/actions/runs/53229593600), [prepared statements](https://github.com/auenkr/temporal-rs/actions/runs/53229593516), [transport](https://github.com/auenkr/temporal-rs/actions/runs/53229596119), [Matching stores](https://github.com/auenkr/temporal-rs/actions/runs/53229596840), [fairness](https://github.com/auenkr/temporal-rs/actions/runs/53229596271), and cluster [metadata](https://github.com/auenkr/temporal-rs/actions/runs/53229596272), [one node](https://github.com/auenkr/temporal-rs/actions/runs/53229596287), [three nodes](https://github.com/auenkr/temporal-rs/actions/runs/53229596274) and [replicas lost in flight](https://github.com/auenkr/temporal-rs/actions/runs/53229598817).
* [History readiness](https://github.com/auenkr/temporal-rs/actions/runs/53229593515).
* [Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53229593590): 2264 tests passed, 0 failed, 128 ignored. 23 sets of 22 scenarios passed.

## Ignored tests

All 128 ignored executions (126 distinct tests, none new) ran and passed on the candidate. [ignored-tests.tsv](ignored-tests.tsv) has the run for each.

* 88 through 30 direct dispatches, 2 in a CI step, 37 through [callers](https://github.com/auenkr/temporal-rs/actions/runs/53229594302), and [`live_markers`](https://github.com/auenkr/temporal-rs/actions/runs/53229594312) with Rust History on standby only and on both clusters. The drivers are on `wip/ignored-batch18` at `653b6f1c6`.
* `interop::node`, `ledger_pending_targets` and `produce_lookup_history` are child processes. Their evidence is the parent: `TestBacklogInterop` on three stores, the 32 cases of `ledger.py`, and `TestLookupReplay`.

## Running this again

The scripts and lists are in [batch-verification](batch-verification). Replace the branch names in the lists first.

1. Push the candidate. Commit it with `[skip ci]`.
2. Push driver branches on top of it for workflows that are not on main. Set every `actions/checkout` to `ref: <candidate>`, also in files reached through `workflow_call`, because those otherwise check out the driver. The batch 18 drivers are `wip/preflight-b30c85025`, `wip/focused-b30c85025` and `wip/ignored-batch18`.
3. Run preflight first. A refresh of `rpc.tsv` changes the candidate SHA.
4. Push temporary refs at the candidate for runs that would cancel each other: `persistence.yml` allows one per ref, and so do the `scheduler_claim_*` scenarios of `evals.yml`. Delete them afterwards.
5. `dispatch.sh <sha> regressions.list ids`, and the same with `ignored.list`.
6. `wait.sh ids 6500 <candidate-sha> <driver-sha>...`. It waits for the listed run IDs only, because other workers run at the same time.

Scheduler scenarios need `iterations=1`. The default of 10 fails on the second one.

### Waiting for runs

* `gh run list --json` has no `attempt` field. A query with it always fails, and the batch 17 waiter hid that error until its time limit. Use the REST field `run_attempt`, print query errors, and stop after five in a row.
* The API limit of 5,000 requests an hour is shared by all workers. The first batch 18 waiter asked for each of 51 runs every 30 seconds and used it up, so other workers' `gh` calls may have failed for a time before 02:20 UTC on 2027-01-02. `wait.sh` makes one list request per head SHA each minute.
* If a script runs another command after the waiter, its exit code hides the waiter's. Read the output.

## Artifact verification

The 51 runs have 65 artifacts (1.77 GB). All are unexpired and match the SHA-256 digests GitHub reports, hashed as a stream.

The 199 executed jobs were all successful. None of their logs contains a failed test, panic or Actions error, and all but one record the full candidate SHA. The exception is the Worker compatibility `sdk` job, as in batch 17: its run is on the candidate commit. The other 33 jobs were skipped by their conditions.

## Remaining limits

* Go and Rust differ for closed scheduler targets, on purpose and only in the fixture build. After exhausted retries Rust records an action that Go drops. Rust refuses a deleted target or a reused ID and keeps the start pending, without a way to resolve it. A later Go owner then creates a second run or drops the start. See [scheduler-registration-lookup.md](scheduler-registration-lookup.md).
* Scheduler registration stays disabled. Missing targets, a decision protocol shared with Go, concurrent hosts and production storage are open.
* A visibility write that is kept during an outage can bring a deleted record back after `dual` to `off` to `dual`. Go does the same. The fix is deferred, see below.
* Handoff checks are evals, not a server feature. They used one owner at a time, and no Cassandra.
* The callable ignored tests and `live_markers` still have no caller on main.

## Deferred

These source commits are newer than the requested ranges and not in the candidate:

* Scheduler `148e2b0db..4d29dd08c` on `wip/scheduler-handoff-readiness`: ambiguous starts and a planned handoff check.
* Handoff `4290dc045..9c8960a91` (retries that fall due) and `7adb197e6..988ee9921` on `wip/jan02-handoff-offline-retries`. The latter changes request retries in the Rust Frontend.
* Visibility `172225d45..ed6289ae6` on `t3/elasticsearch-dual-store-visibility`: stops delayed writes from restoring deleted records.
* Cassandra `753959627..8a4d14090` on `t3/cassandra-namespace-deletion`: namespace deletion with Go and Rust Workers.
