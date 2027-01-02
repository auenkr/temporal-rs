# Schedules from Go's SDK that History runs

Go's SDK always sends a jitter, even zero, and leaves the overlap policy empty
unless one is chosen. Rust's History now runs such schedules.

## Rules

- **Two times per action.** The nominal time is the boundary of the interval. It
  names the workflow and is compared with `end_time`. The actual time is the
  boundary plus the jitter. It is the schedule time that Describe shows, and it
  decides whether the action is due or missed.
- **The jitter is a function.** It hashes the boundary and
  `{namespace ID}-{schedule ID}`, and ends before the next boundary
  (`with_jitter` in `temporal-schedule`). Any owner computes the same time again, so
  `active.rs` checks a persisted start by recomputing it.
- The request ID hashes both times in milliseconds.
- **The mark of the generator** is the actual time of the last action it
  processed. It does not move when nothing was due. Otherwise an action whose
  boundary is over but whose jitter is not would be lost.
  `EnableGeneratorJitterFix` off restores that loss, as in Go.
- **The listed future actions** start after the latest of now, the update time
  and the mark. An action between its boundary and its time is therefore not
  listed, although it still runs. Go does the same.
- **An overlap policy of 0 stays 0** in the schedule and means Skip. Buffered starts
  hold the resolved policy.
- A trigger runs now and has no jitter. A backfill has the jitter of the spec.

## Placeholders

A schedule that is a workflow has a placeholder (sentinel) in History. Patch and
Update must answer NotFound for it: only then does Frontend ask the workflow.
Creating a schedule over one is NotFound too, `schedule is a sentinel`, which
Frontend turns into its own error. Migration still gets Unavailable.

## Comparisons

- `recordJitter` in `evals/chasm/scheduler_invoker_test.go.txt` writes what Go's
  spec processor and generator make of 4368 steps: seven jitters, the fix on and
  off, both overlap policies, catch-up window and end time.
  `jittered_actions_as_in_go` in `retry.rs` continues from each and compares
  starts, missed actions, mark, listed times, timer and requests (chasm.yml).
- `TestCassandraSchedulePause` creates, pauses, updates and deletes schedules with
  the unmodified SDK while Frontend, History and Matching are replaced, and
  compares every time with Go's compiled spec. `TestCassandraWorker` pauses and
  unpauses a schedule that is a workflow. Both also run on PostgreSQL
  (cassandra-worker-ring.yml).

## Still refused

- Creation: a paused schedule, a memo, search attributes or an initial patch
  that is not empty, calendars, several intervals, a phase, an interval outside 5 s
  to 1 day, a catch-up window with fractions, and the other overlap policies.
- An update while a start is buffered.
- If a creation repeats with the request ID of its own placeholder, Go closes the
  placeholder and tries again. Rust does not.

## Deletion with starts on record

A schedule whose overlap policy tracks completions (the default, Skip, among them) keeps its
last ten starts in the invoker, also completed ones. Rust refused to close such a schedule.
**Frontend hid the refusal:** `DeleteSchedule` deletes in both stacks and succeeds if either
does, and the V1 sentinel was deleted. The SDK reported success while the schedule went on.

- `active::close` now accepts starts in any state, as `Scheduler.Delete` does. They stay in the
  tree. Tasks of a closed schedule are dropped, so a start that waits is never sent, and the
  result of one that was being sent is not recorded.
- A callback for a started action that arrives after the deletion is recorded, as in Go, and
  nothing follows from it. Before, this only worked if the schedule was paused.
- With `eval-scheduler-chain` a start on record still prevents closing, since the grants rely
  on a live owner.
- After deleting, always check with Describe. The answer of `DeleteSchedule` proves nothing.

## Runs

`81560d0cc` merges main at `58960e410`. `1019ba850` is the same code before the merge.

| Run | Commit | Result |
| --- | --- | --- |
| [53294231451](https://github.com/auenkr/temporal-rs/actions/runs/53294231451) | `81560d0cc` | `cassandra-worker-ring.yml`: checks and all 32 combinations |
| [53294222886](https://github.com/auenkr/temporal-rs/actions/runs/53294222886), [53294225644](https://github.com/auenkr/temporal-rs/actions/runs/53294225644), [53294228541](https://github.com/auenkr/temporal-rs/actions/runs/53294228541) | `81560d0cc` | CI, CHASM interop, schedule compatibility |
| 53294234815, 53294237475, 53294240066, 53294245013, 53294247648, 53294250696 | `81560d0cc` | `scheduler_` sentinel, create, delete_guards, reverse, patch and handoff_ready passed |
| [53294242487](https://github.com/auenkr/temporal-rs/actions/runs/53294242487) | `81560d0cc` | `scheduler_public` failed in `scheduler_collision`, see "shard closed" below. It passed on `3b06545ac` |
| [53271576669](https://github.com/auenkr/temporal-rs/actions/runs/53271576669) | `1019ba850` | `cassandra-worker-ring.yml`: checks and all 32 combinations, 8 of them with PostgreSQL |
| [53259305762](https://github.com/auenkr/temporal-rs/actions/runs/53259305762) | `3b06545ac` | The same 32 passed; only formatting failed |
| [53254984596](https://github.com/auenkr/temporal-rs/actions/runs/53254984596) | `e75b0c1a2` | Before the fix: `Schedule go, rust` still described the deleted schedule |
| [53271567261](https://github.com/auenkr/temporal-rs/actions/runs/53271567261), [53271570261](https://github.com/auenkr/temporal-rs/actions/runs/53271570261), [53271573614](https://github.com/auenkr/temporal-rs/actions/runs/53271573614) | `1019ba850` | CI, CHASM interop, schedule compatibility |

## Two evals that fail now and then

Neither comes from this work.

- **`unexpected stale rejection ... shard closed`** in `buffer_one`, `patch`, `mixed`
  and `public`.
  A paused Rust History continues after its replacement took the shard. Its late write is
  refused, but the shard sometimes already closed by itself, and `cluster.go` only accepts
  the error that names both range IDs. It also failed on `7ac41276f`
  ([53284745846](https://github.com/auenkr/temporal-rs/actions/runs/53284745846)): 1 of 139
  handovers from Rust there and on main, 4 of about 169 with these changes before
  main was merged, too few to tell the rates apart. The cause of the early closing is not proven.
- **`connection refused` on port 7234** in `scheduler_unlimited_replay`
  ([53284022948](https://github.com/auenkr/temporal-rs/actions/runs/53284022948)): Go's
  Frontend returns the error of its last dial after History was away for 31 s. It happened
  with a Go and with a Rust replacement.
