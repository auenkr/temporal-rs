# Planned handoff with running and retrying activities

This extends [replacing History during an interrupted Matching handoff](planned-handoff-history.md) to activities that are already started, being canceled or in retry backoff, and to replacing History before Matching. The same operator rules apply: a complete quiesced inventory, a unique worker instance key, one owner at a time, and an explicit replay of the saved ShutdownWorker.

## Main result

Losing the drain strands workflow bindings, not activity attempts. In all 20 jobs, with both replacement orders:

- A started activity stayed on its original attempt. Its original token kept working for heartbeats, completion or cancellation, before and after the replacements and after the replay.
- An activity in backoff kept its attempt, failure, heartbeat details and exact next attempt time through both replacements, the replay and the rebind. No retry started before that time.
- Activity progress did not release a binding. Only the explicit replay recovered the stranded runs.

For operators:

- Let the old worker process finish its started activities, even after its shutdown request. Nobody else holds those tokens.
- Include activity state in the inventory. Queued, started, canceling and backoff activities need different handling.
- Replacing History first does not stop the drain. The live Matching owner keeps releasing runs until it is replaced.

## Exactly-once effects, not execution

Each activity recorded one started event and one terminal event. That is not exactly-once execution. The two retried activities in each run were delivered twice: attempt 1 failed and attempt 2 completed. History writes the started event only when the activity closes, so it shows attempt 2 with the last failure, and no separate event for attempt 1. Activity code must still be idempotent.

## Activity states

Each of two groups, one unversioned and one pinned to a fresh Worker Deployment version, has one worker key and 16 runs. Each run holds seven pending activities. An eighth finished during setup.

| Activity | Queue | State during the handoff | Finished by |
| --- | --- | --- | --- |
| queued-session | sticky | Scheduled, attempt 1, never started | Fresh worker, attempt 1 |
| queued-plain | normal | Scheduled, attempt 1, never started | Fresh worker, attempt 1 |
| started-session | sticky | Started, attempt 1 | Original token, after the replay |
| started-plain | normal | Started, attempt 1 | Original token, while stranded |
| canceling-session | sticky | Started, cancellation requested | Original token, canceled after the replay |
| backoff-session | sticky | Scheduled, attempt 2, future next attempt time | Fresh worker, attempt 2 |
| backoff-plain | normal | Scheduled, attempt 2, future next attempt time | Fresh worker, attempt 2 |

Describe reports both queued and backoff activities as `SCHEDULED`. Tell them apart by `NextAttemptScheduleTime`, which is set only during backoff. The attempt number is not enough, because a dispatched retry is also queued at attempt 2.

## What each job does

1. Put every activity in its state, wait for the runs' rows to leave `transfer_tasks`, then lose both shutdown replies and wait for partial drains.
2. Replace Matching then History, or History then Matching.
3. Compare every activity with the manifest through both Frontends, including exact times. Check the refusals, heartbeat with the original tokens and complete started-plain.
4. Wait 5 seconds. Bindings must not change. Then replay explicitly through both listeners and wait for readiness.
5. Compare again, heartbeat again, complete started-session and cancel canceling-session with the original tokens.
6. Bind every run to a fresh session worker, take the queued activities, then wait for the retries.

Only canceling-session's heartbeats reported a cancellation request. Using a token again after completion or cancellation returned NotFound, as did heartbeats with the token of a failed attempt. Final histories matched through both Frontends, with exact event counts, outcomes, bindings and deployment versions.

## Refusals

Besides the six cases in the [planned Matching handoff](planned-matching-handoff.md), replay was refused with `sends=0` for a manifest with:

- a missing run, a missing started activity or a missing original token
- a started activity listed as queued, or a backoff activity listed as queued
- a retry time changed by 1 ms, or the wrong attempt
- a pending cancellation left out

The guard is still eval code only.

## Evidence

[Actions 53207046928](https://github.com/auenkr/temporal-rs/actions/runs/53207046928) passed the build, all 20 new jobs, and the 10 sequential and 12 handoff jobs from the earlier ranges, on 5af9cf8ffae09f9afaae4fc461646f9b01395296 with Go 6f1263af4e13f70502187053004d4680d582e043. The [driver](https://github.com/auenkr/temporal-rs/blob/754ca8b2d524220c4d2f065438d9efeb98789638/.github/workflows/persistence.yml) is 754ca8b2d524220c4d2f065438d9efeb98789638.

Cells show bindings as unversioned/versioned, out of 16 each. Go → Go for both services is the Go-only control.

| Replaced first | Matching | History | Store | Partial drain | After first | After second and before replay |
| --- | --- | --- | --- | --- | --- | --- |
| Matching | Go → Go | Go → Go | PostgreSQL | 15/14 | 15/14 | 15/14 |
| Matching | Go → Go | Go → Go | MySQL | 14/14 | 14/14 | 14/14 |
| Matching | Go → Rust | Go → Rust | PostgreSQL | 14/14 | 14/14 | 14/14 |
| Matching | Go → Rust | Go → Rust | MySQL | 14/15 | 14/15 | 14/15 |
| Matching | Go → Rust | Rust → Go | PostgreSQL | 14/14 | 14/14 | 14/14 |
| Matching | Go → Rust | Rust → Go | MySQL | 14/14 | 12/12 | 12/12 |
| Matching | Rust → Go | Go → Rust | PostgreSQL | 12/13 | 12/13 | 12/13 |
| Matching | Rust → Go | Go → Rust | MySQL | 14/14 | 14/14 | 14/14 |
| Matching | Rust → Go | Rust → Go | PostgreSQL | 14/14 | 14/14 | 14/14 |
| Matching | Rust → Go | Rust → Go | MySQL | 15/14 | 15/14 | 15/14 |
| History | Go → Go | Go → Go | PostgreSQL | 14/14 | 7/4 | 7/4 |
| History | Go → Go | Go → Go | MySQL | 14/14 | 5/6 | 5/6 |
| History | Go → Rust | Go → Rust | PostgreSQL | 14/14 | 6/6 | 6/6 |
| History | Go → Rust | Go → Rust | MySQL | 12/12 | 4/7 | 4/7 |
| History | Go → Rust | Rust → Go | PostgreSQL | 14/14 | 8/5 | 8/5 |
| History | Go → Rust | Rust → Go | MySQL | 14/15 | 9/10 | 9/10 |
| History | Rust → Go | Go → Rust | PostgreSQL | 14/14 | 7/6 | 7/6 |
| History | Rust → Go | Go → Rust | MySQL | 14/14 | 4/6 | 4/6 |
| History | Rust → Go | Rust → Go | PostgreSQL | 14/14 | 6/6 | 6/6 |
| History | Rust → Go | Rust → Go | MySQL | 14/14 | 8/7 | 8/7 |

The new jobs cover 640 runs and 5,120 activities, 1,280 of them retried once. Explicit replay recovered 403 stranded bindings: 276 with Matching first and 127 with History first. Within each group, the latest retry started 4 to 558 ms after its scheduled time. These are observations, not thresholds.

To reproduce on a disposable Actions runner, follow the setup in the planned Matching handoff, then run `bash scripts/planned-handoff-running.sh <control|go|rust> <go|rust> <matching|history>` from evals/. The control needs Go History.

## Fixture lesson

A session worker's sticky activity poll can also take an ordinary activity from the normal queue, as its workflow poll can. The first run, [53205332671](https://github.com/auenkr/temporal-rs/actions/runs/53205332671) on defe68d8f, wrongly expected an empty poll. One new job failed at the takeover, after its handoff checks had passed, and the rest of the run was cancelled. The fixture now empties the normal queue first and accepts an ordinary retry from either poll.

## Integration

Branch `wip/jan02-handoff-running-activities` starts at 78439d5d0d514adc7310857fc041d627c1e8e0c2, the unchanged tip of `wip/jan02-handoff-history-activities`. The new range is `78439d5d0..wip/jan02-handoff-running-activities`: defe68d8f, then 5af9cf8ff (tested), then documentation only. It changes only evals/ and doc/. Apply it after the two earlier ranges. A trial three-way merge of 5af9cf8ff onto main 0172717ce with base bbe1c0e72 was clean, but that merged tree has not been built or run.

## Limitations

- The 4 minute backoff outlasts the recovery on purpose. A retry that falls due while its run is stranded or unbound is covered in [the follow-up](planned-handoff-due.md).
- Activity timeouts, pause, reset, a second failure, and failure of a started activity after the handoff are not covered.
- Cancellation is requested before the shutdown. Requesting it during the handoff, and for queued and backoff activities, is covered in [the follow-up](planned-handoff-due.md).
- For failed attempts, only heartbeats with the old token are checked here. [The follow-up](planned-handoff-due.md) also tries completions, failures and cancellations.
- No activity request is in flight while a service is being replaced. Heartbeats are sent before the shutdown, after both replacements and after the replay, not between the two replacements. [The follow-up](planned-handoff-due.md) adds heartbeats there.
- Bindings were observed for about 5 seconds before the replay, and only with transfer tasks already deleted.
- Each worker has one pinned version. Routing changes, Cassandra, single-session workers, multiple partitions or hosts, abrupt exits, overlapping owners and actual key reuse are not covered.
