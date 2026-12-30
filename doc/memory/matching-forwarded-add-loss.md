# Matching lost while a child partition forwards a task

Branch `t3/claude-matching-forwarded-add-loss`. It starts from
`t3/claude-matching-start-loss-forwarded` (see [matching-start-loss.md](matching-start-loss.md)),
because it uses the helpers and the Rust fix of that branch. No further Rust change was needed.

History adds a task to partition 1. That partition forwards it to the root, where the worker
polls. The host of the root or of the child is killed (SIGKILL) on the way. Go and Rust gave
workers and History the same results in every combination.

## How it works

`evals/testdata/matching/forwarded_add_loss_test.go`, run by `matching-forwarded-add-loss.yml`:

- Relays between all services, as in the start loss check. This one also changes the target of
  History's `Add*Task` from the root to partition 1, as if the load balancer had picked it.
- Root and child are on different hosts. One host dies and is replaced. The other (the
  survivor) keeps running.
- The task is stored at the child before the worker polls, or matched at once (sync).
- One reply is held until the host is dead:
  - `history`: History's answer to `Record*TaskStarted`.
  - `forward`: the root's answer to the child's forwarded `Add*Task`.
  - `poll`: the root's answer to the worker. Only with a lost root.
  - `add`: the child's answer to History. Only with a lost child, and sync.
- If only the child dies, the root gets the held `history` reply after the crash.
- After the crash a worker polls the root all the time, so a second delivery would be seen.
  The check loads the child again, because a lost child loads only when something uses it.

There are 22 cases for each combination, with workflow tasks and activities with retries.
The lost timeout is 30s.

## Results

Run 52658598511, commit `99604b567`: Go and Rust as victim, successor and survivor, so 8
combinations, two rounds each. All 16 passed, with 352 case results. In each case the answers of History, the
attempt that the worker got and the rows left in the database were the same everywhere.

| Lost host, reply | What the worker gets |
| --- | --- |
| Root, `history` or `poll` | attempt 2, after the timeout of the lost start |
| Root, `forward` | attempt 1, once |
| Child, any reply | attempt 1, once |

Attempt 2 came 30.0 to 31.0s after the lost start. Each workflow completed with the expected events.
Where the worker has attempt 1, the attempt could be completed after the crash.

What happens to the task that the child had forwarded:

| Lost host, reply | Stored at the child | Sync workflow task | Sync activity |
| --- | --- | --- | --- |
| Root, `history` or `forward` | forwarded again, refused | the child stores it and answers OK, then as stored | the same |
| Root, `poll` | nothing | nothing | nothing |
| Child, `history` or `forward` | read and forwarded again, refused | `Add` fails, nothing more | `Add` fails, sent again, refused |
| Child, `add` | not possible | `Add` fails, nothing more | `Add` fails, sent again, refused |

"Refused" is `AlreadyExists` from History. The root drops the task and answers OK to the child,
and no worker sees it. So a forwarded task can be offered twice, but only History's record
decides who runs it.

- The child repeats a forward that fails with Unavailable until the new root answers. That was
  about 10 to 15 calls during the outage, from Go and from Rust.
- If the child dies during the root's call to History, the forwarded `Add*Task` ends with
  Canceled, but the root still gives the task to the worker.
- History does not send a workflow task again that has started. It has no such check for an
  activity.
- The row of a finished task stays in the database at a surviving child for a while, in both.

Two runs had one more forwarded call in each case that repeats the forward to a lost root. The
surviving host answered it with Canceled. The log of one of them shows why: for 133ms the
survivor saw no other Matching host, so it owned the root itself, without a poll. Then the new
host joined, and the child forwarded the task there, with the same result. In the other runs of
that round the survivor logged no such gap. Both runs were Rust to Go, with a Go and a Rust
survivor (2 of 4 such runs, 0 of 12 others). Whether that is more than chance is not known.

## Limits

- Frontend, History and Worker are Go, and the database is PostgreSQL.
- Two partitions, so one level of forwarding. Workers polled the root's host directly.
- Unversioned workers and default priority. Pinned tasks, sticky queues, queries, Nexus and
  standalone activities were not run.
- One host died at a time. Root and child on the same dead host were not tested with forwarded
  tasks.
- The new host served within a second. A long outage was not tested. History's `Add*Task` for
  activities would then back off after 10 fast tries.
