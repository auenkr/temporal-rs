# Replacing History during an interrupted Matching handoff

This extends the [planned Matching handoff](planned-matching-handoff.md) with sequential History replacement, versioned workers and queued activities. The same operator rules apply: a complete quiesced inventory, a unique worker instance key, an explicit replay of the saved ShutdownWorker, and one owner at a time.

## Main result

Replacing History can release stranded bindings, but only while their executed transfer tasks are still stored. Never rely on it.

| Interrupted drain when History was replaced | Bindings afterwards, all 10 jobs |
| --- | --- |
| Transfer tasks not checked for deletion, seconds after the interruption | All released before any replay |
| Transfer tasks deleted by a History checkpoint | None released until the explicit replay |

The Go-only control behaved the same way, so this is not specific to Rust. The likely mechanism, read from source and not traced per run: a new History owner loads the stored transfer tasks and pushes them again. Matching has no live poller for the retired sticky queue and reports the worker unavailable, and History then unbinds the run (`UnbindFromDeadWorker` in pinned Go, `services/history/dispatch.rs` in Rust). After a checkpoint deletes those rows, nothing pushes the work again.

For operators:

- Zero bindings after a History replacement must still be confirmed by the normal readiness checks.
- Do not replace History in the hope of recovering a stranded drain. The outcome depends on checkpoint timing (default interval 30 seconds).
- The explicit replay recovered the bindings that remained after replacement in every settled case.

## What each job does

Each group is one worker key with 16 runs. Each run is left with a queued workflow task and a queued session activity on the sticky queue, plus an ordinary activity on the normal queue. Groups come in pairs, one unversioned and one pinned to a fresh Worker Deployment version.

1. Lose the shutdown reply, wait for a partial drain, replace Matching, then replace History straight away. Record the bindings for 10 seconds, then replay explicitly through both listeners.
2. On the live Matching owner, start two more drains and replace History back while they are partial. Nothing is replayed until every binding is released. One deliberate duplicate follows.
3. Repeat step 1 in the return Matching direction, but wait for the runs' rows to leave `transfer_tasks` before replacing History. Bindings must be unchanged after 10 seconds, then the explicit replay must recover them.
4. Start two fresh keys with two runs each, on the step 3 queues with the same worker identities. Replay all four retired requests from steps 1 and 3 twice. The fresh workers must stay registered, loaded and bound until their own shutdown.

After each release, a fresh session worker takes over. Each job checks 100 runs and 200 activities for:

- Identical histories from both Frontends, with exact event counts: one signal, three workflow tasks scheduled, started and completed, two activities scheduled, started and completed at attempt 1, and one completion.
- Bindings of old key, new key, new key, and the expected deployment version on every workflow task completion.
- No duplicate, missing or foreign run on any poll.
- Final completed state in SQL.

## Refusals

Both stranded rounds ran the refusals for both groups, before and after the History replacement, so eight times per job. All logged `sends=0`. The six existing cases are in the linked document. Four are new, for a manifest that differs from the pending activities History reports:

| Manifest | Refused as |
| --- | --- |
| Run has no activity entry | incomplete inventory |
| Ordinary activity missing | incomplete inventory |
| Session activity missing | incomplete inventory |
| Unknown extra activity | incomplete inventory |

Any pending activity that had started, failed or passed attempt 1 would also stop the replay.

## Versioned queues

- Sticky partitions have no versioned queues. Versioned and unversioned workers drain from the same default sticky queue, so the unversioned partition probe is correct for both.
- Ordinary activities of a pinned run wait in the version's own queue. The fixture checks that the default queue holds none.
- The version is created only by its own polls, for both task types. The fixture retries one start request until the version is visible. It makes no deployment API calls and no routing changes.

## Fixture lesson

Pinned Go lets a session worker's sticky workflow poll take an older task from the normal queue. That starts the run, binds it to the poller and reissues its session activities. A takeover check must bind every run from the normal queue before polling the new sticky workflow queue. The first run, [53195630083](https://github.com/auenkr/temporal-rs/actions/runs/53195630083) on d9f53cc0b, got this wrong. Five sequential jobs failed, including a Go-only control, and the other five were cancelled.

## Evidence

[Actions 53197214958](https://github.com/auenkr/temporal-rs/actions/runs/53197214958) passed the build, 10 sequential jobs and all 12 existing handoff jobs on 44f23c649cee5964498ab80361bb87638aa004f1 with Go 6f1263af4e13f70502187053004d4680d582e043. The [driver](https://github.com/auenkr/temporal-rs/blob/0ed4d5e3d8df8f6928e88e7a3356ddc2d1c68775/.github/workflows/persistence.yml) is 0ed4d5e3d8df8f6928e88e7a3356ddc2d1c68775. Stores are PostgreSQL 17.5 and MySQL 8.4. The build job also passed gofmt on the handoff files, go vet and the registration checks.

Cells show bindings as unversioned/versioned, out of 16 each.

| Matching | History | Store | Step 1 before → after | Step 2 before → after | Step 3 before → after |
| --- | --- | --- | --- | --- | --- |
| Go → Go → Go | Go → Go → Go → Go | PostgreSQL | 12/12 → 0/0 | 14/13 → 0/0 | 14/14 → 14/14 |
| Go → Go → Go | Go → Go → Go → Go | MySQL | 15/14 → 0/0 | 14/14 → 3/3 | 14/14 → 14/14 |
| Go → Rust → Go | Go → Rust → Go → Rust | PostgreSQL | 14/14 → 0/0 | 14/14 → 0/0 | 14/14 → 14/14 |
| Go → Rust → Go | Go → Rust → Go → Rust | MySQL | 14/14 → 0/0 | 14/14 → 2/0 | 14/14 → 14/14 |
| Go → Rust → Go | Rust → Go → Rust → Go | PostgreSQL | 14/15 → 0/0 | 14/14 → 0/0 | 14/14 → 14/14 |
| Go → Rust → Go | Rust → Go → Rust → Go | MySQL | 14/14 → 0/0 | 14/14 → 5/3 | 14/15 → 14/15 |
| Rust → Go → Rust | Go → Rust → Go → Rust | PostgreSQL | 15/15 → 0/0 | 15/14 → 2/4 | 12/13 → 12/13 |
| Rust → Go → Rust | Go → Rust → Go → Rust | MySQL | 14/14 → 0/0 | 14/14 → 3/0 | 14/14 → 14/14 |
| Rust → Go → Rust | Rust → Go → Rust → Go | PostgreSQL | 12/12 → 0/0 | 15/14 → 0/0 | 14/14 → 14/14 |
| Rust → Go → Rust | Rust → Go → Rust → Go | MySQL | 14/14 → 0/0 | 14/14 → 1/0 | 14/14 → 14/14 |

That is 1,000 runs and 2,000 activities, and 278 settled bindings recovered by explicit replay. The counts are observations, not timing thresholds.

To reproduce on a disposable Actions runner, follow the setup in the linked document, then run `bash scripts/planned-handoff-history.sh` from evals/ with `control go`, or `go` or `rust` for Matching followed by `go` or `rust` for History.

## Integration

Branch `wip/jan02-handoff-history-activities` starts at ca214427e198f38f31add232f6139b2492cf2bf1, the unchanged tip of `wip/jan02-planned-handoff-main`. The new range is `ca214427e..wip/jan02-handoff-history-activities`: d9f53cc0b, then 44f23c649 (tested), then documentation only. It changes only evals/ and doc/. Apply it after the existing range. Main is now batch 16, 0172717ce4c1ad338dd45c739a0288d63419e658, and contains neither range. To apply both there, use `bbe1c0e72..wip/jan02-handoff-history-activities`. A trial three-way merge of 44f23c649 onto it with base bbe1c0e72 was clean, but that merged tree has not been built or run.

## Limitations

- Step 2 cannot attribute a release. The live Matching drain and re-executed transfer tasks can both unbind a run. In four of ten jobs, all on PostgreSQL, no bindings were left by the first read after History returned.
- Step 1 never had bindings left to recover after the History replacement. Replay there is a duplicate. Step 3 is the recovery evidence.
- Step 3 covers only the return Matching direction within a job. The matrix covers both languages in each role.
- Matching is always replaced before History in the stranded rounds. The reverse order is covered in [running and retrying activities](planned-handoff-running.md). Stopping both at once is not covered.
- Each worker has one pinned version. Current or ramping versions, routing changes, version changes during a drain and auto-upgrade behavior are not covered.
- Activities are queued only. Started, heartbeating and retrying activities are covered in [the follow-up](planned-handoff-running.md). Timed-out activities are not covered.
- Cassandra, single-session workers, multiple partitions, multiple hosts, abrupt exits, overlapping owners and actual key reuse are not covered.
- The guard, allocation counts and completeness flag remain eval inputs. No server code or default changed.
