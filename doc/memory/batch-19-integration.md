# Batch 19 integration evidence

Candidate: branch `wip/combined-5e5ea49fb` at `58960e410cbeb1bcd4de0f4abb5f7cc8ba81d386`, Go `6f1263af4e13f70502187053004d4680d582e043`. It starts at main `5e5ea49fb3b8c963f22f9fffcfe6baee5c077484` (batch 18). Promoted on 2027-01-02: main was fast-forwarded to this commit. This note is outside the candidate.

## Integration boundaries

| Commit | Source range | Content |
| --- | --- | --- |
| `9f13a64ac` | `5255314c7..9c8960a91` | Handoffs with retries that fall due and cancellations |
| `a5a7af45d` | `5e5ea49fb..7ac41276f` | Cassandra namespace deletion and paused schedules |
| `5b2efadbf` | `5e5ea49fb..ba504ab95` | Scheduler handoff readiness and ambiguous starts |
| `58960e410` | none | Line numbers in `core-parity/rpc.tsv`, copied from the Actions inventory |

The commits are squashed, without source ancestry. Scheduler code stays behind `eval-scheduler-chain` and is not registered.

## Result

All 53 runs succeeded: 237 jobs passed and 36 were skipped by their conditions. Two runs needed a second attempt, see below.

* [Preflight](https://github.com/auenkr/temporal-rs/actions/runs/53261083504), driver `cc9f08261` on `wip/preflight-batch19`.
* [Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53263646025): 2264 tests passed, 0 failed, 128 ignored.
* [Planned handoffs and drains](https://github.com/auenkr/temporal-rs/actions/runs/53261087694), driver `224f02954` on `wip/focused-batch19`: 69 jobs, among them 12 Matching handoffs, 10 sequential, 20 with running activities, 20 with due retries and 6 drain jobs.
* [Cassandra ring, lost replies, Worker and namespace deletion](https://github.com/auenkr/temporal-rs/actions/runs/53263654865): 26 jobs. `Ring`, `LostReply`, `Worker`, `Schedule`, `DeletionGo` and `DeletionRust` each ran in all four Go and Rust orders.
* Scheduler, one iteration each: [owner mTLS](https://github.com/auenkr/temporal-rs/actions/runs/53263652168), [Go target](https://github.com/auenkr/temporal-rs/actions/runs/53263652228), [closed target](https://github.com/auenkr/temporal-rs/actions/runs/53263652339), [handoff readiness](https://github.com/auenkr/temporal-rs/actions/runs/53263652215).
* [Elasticsearch](https://github.com/auenkr/temporal-rs/actions/runs/53263645937), [History readiness](https://github.com/auenkr/temporal-rs/actions/runs/53263646138), [Cassandra combined processes](https://github.com/auenkr/temporal-rs/actions/runs/53263652336) and the other runs in [regressions.list](batch-verification/regressions.list).
* All 128 ignored executions (126 distinct tests, none new) ran and passed. [ignored-tests.tsv](ignored-tests.tsv) has the run for each. Drivers are on `wip/ignored-batch19` at `7d5bc6a89`. Child process tests are proved by their parent, as in batch 18.

No log of a passing attempt contains a failed test, panic or Actions error. All but one record the candidate SHA. The exception is the `sdk` job of Worker compatibility, which has no checkout. The runs have 70 artifacts (1.90 GB): all match the SHA-256 digests GitHub reports, hashed as a stream.

## Two first attempts failed

| Run | Job | First join took |
| --- | --- | --- |
| [53261092135](https://github.com/auenkr/temporal-rs/actions/runs/53261092135) | live markers, `compare (standby)` | 77 s |
| [53263646138](https://github.com/auenkr/temporal-rs/actions/runs/53263646138) | History readiness, `standby-receiver` | 66 s |

In both, the pinned Go standby server restarted while the membership rows of its stopped peers still looked alive. Its first ringpop join then took longer than the minute Go allows, and Go gave up. The failing process is Go, before it was ready, so the candidate is not the cause. Only the failed jobs ran again, and both passed on attempt two. `history-integration-checks.md` describes an earlier case. The standby wait queued for batch 20 makes the fixture wait instead.

## Remaining limits

* The scheduler fixture has two known gaps: the workflow pause fallback and SDK jitter. When either is fixed, the known-gap assertion in `cassandra_worker_test.go` must change.
* The limits listed for batch 18 still apply.

## Deferred

* Offline handoff retries, `9c8960a91..98780c1a7` on `wip/jan02-handoff-offline-retries`. An undelivered retry (run 53249722351) and a sticky timeout (run 53254413724) are not explained. Its Frontend change is already on main.
* Everything in `batch-20-integration.md` on `wip/evidence-batch20`. That branch is built on this candidate, so a change here means building it again.
