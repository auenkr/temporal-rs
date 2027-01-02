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
