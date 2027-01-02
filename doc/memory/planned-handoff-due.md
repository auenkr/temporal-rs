# Retries falling due and cancellations arriving during a planned handoff

This extends the [handoff with running and retrying activities](planned-handoff-running.md), which kept every retry timer longer than the recovery. Here real timers fire while workflow bindings are stranded or already released, and the retiring worker cancels activities during the handoff. The same operator rules apply: one owner at a time, a unique worker instance key, and an explicit replay of the saved ShutdownWorker.

No Rust-specific gap was found, so no server code changed. Pinned Go and both mixed directions behaved the same way in all 20 jobs.

## Main results

| Event before any replay | Run still bound to the retired worker | Run already released |
| --- | --- | --- |
| Ordinary retry falls due | Delivered from the normal queue. Binding unchanged | Delivered from the normal queue |
| Session retry falls due | The run is released without a replay. The retry then waits at attempt 2 | The retry waits at attempt 2 |
| Worker cancels a queued or backoff activity | Canceled at once, never delivered later. The run is released | Canceled at once, never delivered later |
| Worker cancels a started activity | The next heartbeat reports it. The original token can still cancel, complete or fail | Same |

- A waiting session retry was delivered only after a fresh session worker bound the run.
- Runs without a due session retry or a cancellation stayed stranded until the explicit replay. Keep the replay. A due retry or a cancellation releases only its own run.
- A failed attempt's token was refused in every phase.

The release mechanism is read from source, not traced per run. The due retry, or the workflow task that follows a cancellation, goes to the retired worker's sticky queue. Matching reports that worker unavailable and History unbinds the run.

## How a cancellation can arrive during a handoff

Only a workflow task completion can request an activity cancellation. The retiring worker holds one started workflow task per run across the shutdown and completes it with the cancel commands. It sends no sticky queue, since its cache is going away.

A run with a started workflow task is not quiesced, and the guard refuses to replay while a bound one exists. For operators: let the old worker finish its workflow tasks before the replay. Those tasks still have their normal timeout, at most two minutes.

## Delivery attempts and durable effects

| Group of 24 runs | Activities | Deliveries to a worker | Started events | Terminal events |
| --- | --- | --- | --- | --- |
| Retry | 60 | 96 | 60 | 60 |
| Cancel | 192 | 144 | 96 | 192 |

- Retry: 36 activities were delivered twice. History records one started event for each, at attempt 2 with the last failure.
- Cancel: the 48 activities in backoff had run once, but have no started event at all. History shows only the schedule, the cancel request and the cancellation. Do not read a missing started event as proof that the code never ran.

Recorded effects happen once. Execution does not, so activity code must be idempotent.

## What each job does

Four groups of 24 runs, each with its own queue and worker key: retry and cancel, each unversioned and pinned to a fresh Worker Deployment version. Every second retry run has a session retry as well as an ordinary one.

1. Start the activities and wait for the runs' rows to leave `transfer_tasks`. Take the workflow tasks that the cancel groups hold, then fail attempt 1 of each retry to start its 90 second backoff.
2. Lose the shutdown replies, wait for partial drains, and replace the first service.
3. Between the replacements, cancel half of each cancel group, heartbeat every started activity and try every failed attempt's token.
4. Replace the second service. Check the refusal, cancel the other half and repeat the probes.
5. Before the timers fire, one fresh worker per retry group waits on the normal activity queue. Verify each retry's exact scheduled time and attempt, then the bindings.
6. Wait at least 5 more seconds and check again. Replay explicitly through both listeners and wait for readiness.
7. Finish the started activities with their original tokens. A fresh session worker binds every run, takes the waiting session retries, and must receive nothing else.

Old tokens were tried during backoff, after the due time, while attempt 2 was running and after it completed, as well as after a cancellation. Each try was a completion plus a failure, a cancellation or a heartbeat, and all returned NotFound. The pending activities then had to match exactly through both Frontends. Final histories had to match through both, with exact event counts, outcomes, bindings and versions.

## Evidence

[Actions 53214553882](https://github.com/auenkr/temporal-rs/actions/runs/53214553882) tested 4290dc045572e0561b270e0ccc1cafddf66a9561 with Go 6f1263af4e13f70502187053004d4680d582e043. The [driver](https://github.com/auenkr/temporal-rs/blob/5846739dcde1cf4b176a7983e46a33cd2255fde7/.github/workflows/persistence.yml) is 5846739dcde1cf4b176a7983e46a33cd2255fde7. It covers the build, 20 new jobs, and the 20 running, 10 sequential and 12 handoff jobs from the earlier ranges. All 63 jobs passed. On the first attempt one `running` job (MySQL, Rust Matching, Go History, History first) failed before any project code ran, because Docker could not set up networking for its MySQL container. It passed when rerun on the same commit.

Cells add the unversioned and versioned groups. Go → Go for both services is the Go-only control.

| Replaced first | Matching | History | Store | Canceled between, bound/released | Canceled after, bound/released | Session retry due, bound/released | Left for replay |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Matching | Go → Go | Go → Go | PostgreSQL | 22/2 | 22/2 | 22/2 | 22 |
| Matching | Go → Go | Go → Go | MySQL | 22/2 | 22/2 | 22/2 | 22 |
| Matching | Go → Rust | Go → Rust | PostgreSQL | 22/2 | 22/2 | 22/2 | 22 |
| Matching | Go → Rust | Go → Rust | MySQL | 22/2 | 22/2 | 22/2 | 22 |
| Matching | Go → Rust | Rust → Go | PostgreSQL | 22/2 | 22/2 | 22/2 | 22 |
| Matching | Go → Rust | Rust → Go | MySQL | 22/2 | 22/2 | 22/2 | 22 |
| Matching | Rust → Go | Go → Rust | PostgreSQL | 22/2 | 22/2 | 22/2 | 22 |
| Matching | Rust → Go | Go → Rust | MySQL | 22/2 | 22/2 | 22/2 | 22 |
| Matching | Rust → Go | Rust → Go | PostgreSQL | 20/2 | 22/4 | 20/4 | 22 |
| Matching | Rust → Go | Rust → Go | MySQL | 22/2 | 22/2 | 22/2 | 22 |
| History | Go → Go | Go → Go | PostgreSQL | 16/6 | 16/10 | 16/8 | 16 |
| History | Go → Go | Go → Go | MySQL | 18/6 | 17/7 | 16/8 | 18 |
| History | Go → Rust | Go → Rust | PostgreSQL | 16/6 | 15/11 | 15/9 | 16 |
| History | Go → Rust | Go → Rust | MySQL | 16/6 | 16/10 | 15/9 | 16 |
| History | Go → Rust | Rust → Go | PostgreSQL | 16/6 | 17/9 | 16/8 | 16 |
| History | Go → Rust | Rust → Go | MySQL | 17/6 | 18/7 | 16/8 | 18 |
| History | Rust → Go | Go → Rust | PostgreSQL | 16/8 | 14/10 | 12/12 | 14 |
| History | Rust → Go | Go → Rust | MySQL | 16/6 | 15/11 | 14/10 | 14 |
| History | Rust → Go | Rust → Go | PostgreSQL | 16/6 | 18/8 | 16/8 | 16 |
| History | Rust → Go | Rust → Go | MySQL | 16/6 | 18/8 | 16/8 | 16 |

The new jobs cover 1,920 runs and 10,080 activities. 370 session retries fell due while bound and 110 while released. 960 runs had their activities canceled, 765 of them while bound. Explicit replay recovered all 380 runs left. No retry started early, and the latest ordinary one started 60 ms after its due time. These are observations, not thresholds.

To reproduce on a disposable Actions runner, follow the setup in the [planned Matching handoff](planned-matching-handoff.md), then run `bash scripts/planned-handoff-due.sh <control|go|rust> <go|rust> <matching|history>` from evals/. The control needs Go History.

## Integration

Branch `wip/jan02-handoff-due-retries` starts at 5255314c7c93825bb51145ef6c81896d454c9256, the unchanged tip of `wip/jan02-handoff-running-activities`. The new range is `5255314c7..wip/jan02-handoff-due-retries`: 4290dc045 (tested), then documentation only. It changes only evals/ and doc/. Apply it after the three earlier ranges. A trial three-way merge of 4290dc045 onto main 0172717ce with base bbe1c0e72 was clean, but that merged tree has not been built or run.

## Limitations

- Retries fall due after both replacements. One falling due between them, or while a service is down, is covered in [the follow-up](planned-handoff-offline.md).
- Before the due time a live poller waited only for ordinary retries. No worker polled for session retries then, so their timing is checked by state, not by a waiting poller.
- With History replaced first, the old Matching owner keeps draining between the replacements. Releases after the early cancellations cannot be attributed to the cancellation alone.
- Each activity fails once and is then completed or canceled. Exhausted retries are covered in [the follow-up](planned-handoff-offline.md). Activity timeouts, pause and reset are not covered.
- The cancel always comes from the retiring worker's held workflow task. Cancellation from a new worker while other runs are stranded, workflow termination, and a held task that times out are not covered. Workflow-level cancellation is covered in [the follow-up](planned-handoff-offline.md).
- No request is in flight while a service is being replaced.
- Each worker has one pinned version. Routing changes, Cassandra, single-session workers, multiple partitions or hosts, abrupt exits, overlapping owners and actual key reuse are not covered.
- The guard, allocation counts and completeness flag remain eval inputs. No server code or default changed.
