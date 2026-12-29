# Matching lost between a recorded start and the poll response

Branch `t3/claude-matching-start-loss`, on top of `t3/claude-matching-crash-delivery`.
It adds a check only. Rust recovers like Go, and no Rust change was needed.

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

## Limits

- Frontend, History and Worker are Go. One Matching host, PostgreSQL, one partition, so
  no poll was forwarded.
- Unversioned workers only. Pinned tasks, sticky queues, queries, Nexus and standalone
  activities were not run. Queries and Nexus tasks have no start in History.
- In the `poll` case the reply had left Matching. A crash inside Matching between the
  two replies was not hit exactly, but lies between the two cases.
- The lost worker never had a token, so a late completion was not tested.
- Only Matching fails. Losing History or the Frontend at the same time was not tested.
