# Matching lost between a recorded start and the poll response

Branch `t3/claude-matching-start-loss` covers one partition and needed no Rust change.
Branch `t3/claude-matching-start-loss-forwarded`, from main, contains the same check and
adds polls that a child partition forwards. That found one Rust difference, now fixed.

History has recorded that an attempt runs, but Matching is killed (SIGKILL) before the
worker gets the task. Nothing gives that attempt to a worker again. The task comes back
when the attempt times out, and not earlier.

## How it works

`evals/testdata/matching/start_loss_test.go`, run by `matching-start-loss.yml`:

- iptables on the runner redirects ports 7234 and 7235 to two relays in the test. The
  relays pass calls on from 127.0.0.3, which the rule skips. The servers are unchanged.
- Each case loses one of two replies, and the relay holds it until Matching is dead:
  - `history`: History's answer to `Record*TaskStarted`. Matching never sees it.
  - `poll`: Matching's answer to the Frontend. Matching has finished with the task.
- The task was either stored before the poll, or went straight to a waiting poll (sync).
- During the outage History must report attempt 1 as started, and PostgreSQL must hold
  one row for each stored task and none for a sync one.
- Matching calls History with a limit of one second for a sync task. These replies are
  held last, and the check fails if a caller gives up before the crash.

All 16 cases (4 kinds, stored or sync, 2 replies) share one crash. Each has its own task
queue with one partition. The lost timeout is 30s, and the replacement served in 0.7 to
1.1s, so a new worker polled for almost the whole timeout.

## Results

Run 52614567058, commit `c80484390`: Go to Go, Go to Rust, Rust to Go and Rust to Rust,
three jobs each. All 12 passed, and the calls of each case were the same in all of them.

| Lost attempt | What the worker gets | After the lost start |
| --- | --- | --- |
| Workflow task | attempt 2, after `WorkflowTaskTimedOut` (StartToClose) | 30 to 31.2s |
| Activity with retries, StartToClose | attempt 2, last failure StartToClose | 30 to 31.2s |
| Activity with retries, Heartbeat | attempt 2, last failure Heartbeat | 30 to 31.2s |
| Activity with one attempt | no activity, a workflow task after `ActivityTaskTimedOut` | 30 to 31.2s |

The times are the range over all kinds. The activity retry interval of 1s is part of
them. No lost poll returned a task, no worker got an attempt twice, and all workflows
completed with the expected events.

Until the timeout the new Matching may offer the task again. History answers
`AlreadyExists` and no worker sees it:

| Task | `history` reply lost | `poll` reply lost |
| --- | --- | --- |
| Stored | 1 offer | 1 offer |
| Sync, workflow task | 0 | 0 |
| Sync, activity | 1 offer | 0 |

- A stored task is read again, since the ack level was not saved.
- In the sync `history` case History's own `Add*Task` call fails too, and History tries
  again. It skips a workflow task that has started, but has no such check for an
  activity, so that one is sent again and refused. In the sync `poll` case the call had
  succeeded.
- Exactly 10 of those `AddActivityTask` calls fail in every run. Go History submits a
  failed task 10 times without a delay (`resubmitMaxAttempts`), then backs off.

## Forwarded polls

`start_loss_forwarded_test.go`: partition 1 is polled and forwards to the root, and the
lost timeout is 40s. A third reply can be lost, `forward`: the root's answer to the child.
With one host, both partitions die. With two, either the root's host or the child's dies,
and the other one (the survivor) keeps running.

Run 52642225120, commit `0e8df594e`: Go and Rust as victim, successor and survivor, one job
for each of the 12 combinations. All passed, with 312 case results. The answers of History
and the `Add*Task` results of each case were the same in all combinations. Attempt 2, or
the timeout, arrived 40.0 to 41.1s after the lost start, and no attempt came twice. The 4
single partition jobs passed again too. Matching unit tests, clippy, reference values and
the backlog interop on three databases passed in run 52642224124.

What the root does with the lost start before the timeout:

| Task | Root lost (alone or with the child) | Only the child lost |
| --- | --- | --- |
| Stored | offered again, refused | the same if the `history` reply was lost, else nothing |
| Sync workflow task, `history` | `Add` fails with Unavailable, no new offer | `Add` fails with Canceled, no new offer |
| Sync activity, `history` | 10 times Unavailable, then sent again, refused | Canceled, then sent again, refused |
| Sync, other replies | nothing | nothing |

"Refused" is `AlreadyExists` from History. No worker sees it.

### Fixed in Rust: a canceled poll is not an internal error

When the child dies during the root's call to History, the root's poll is canceled. Go
finishes the task with that error, so History's `Add*Task` gets `Canceled`. In Rust the
handler of the poll is dropped, and `MatchedTask::drop` reported an internal error. The
handler retry of the `Add*Task` request repeats internal errors. By then no poll waited, so
Rust stored the task and answered OK. History then refused it as `AlreadyExists`.

No worker saw a difference, but Rust stored and offered a workflow task that Go does not.
`MatchedTask::drop` now reports `Canceled`. Tasks from a backlog are offered again after
either error. The retry was found by reading the code; the extra store and its end after
the fix were seen in the runs.

### Same in both: a child forwards a poll only once

Matching forwards with the raw client, without retries (`matchingRawClient` in
`matching_engine.go`). After any error except ResourceExhausted, `forwardPolls` puts the
poll back with forwarding disabled. If the host of the root dies, polls that wait at a
surviving child stay there until they expire, and tasks at the new root do not reach them.

Run 52622791443 showed the cost. The original poll was the only worker, and it returned
empty 99 to 119s after the crash. The task came with the next poll, about 60 to 80s after its
timeout, with every combination read (7 of 8, Go only included). The long poll limit was
2 minutes. A worker that polls after the new root serves gets the task on time, which is
what the check does now. It also requires that the first poll gets nothing. That run failed
because the check expected the first poll to reconnect.

## Limits


- Frontend, History and Worker are Go, and the database is PostgreSQL.
- Forwarded polls went to Matching directly, to choose the partition. There were two
  partitions, so one level of forwarding. Tasks were added to the root only. Forwarded
  tasks are in [matching-forwarded-add-loss.md](matching-forwarded-add-loss.md).
  Heartbeat timeouts ran with one partition only.
- The final forwarded check ran once for each combination.
- Unversioned workers only. Pinned tasks, sticky queues, queries, Nexus and standalone
  activities were not run. Queries and Nexus tasks have no start in History.
- In the `poll` case the reply had left Matching. A crash inside Matching between the
  two replies was not hit exactly, but lies between the two cases.
- The lost worker never had a token, so a late completion was not tested.
- Only Matching fails. Losing History or the Frontend at the same time was not tested.
