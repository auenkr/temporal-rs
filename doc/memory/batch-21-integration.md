# Batch 21 integration queue

Status on 2027-01-02: queued only. Nothing is integrated or tested as a
combination. Batch 20 is frozen at `5050b94b52c88c47cab1587bbdea95cbb5fbada7` and
must not take anything from here. See [batch-20-integration.md](batch-20-integration.md).

## Sources

| Source | Base | Tip | Tested at | Run |
|---|---|---|---|---|
| Child retry delivery, `t3/history-child-retry-delivery`, evals only, needs batch 20 | d9193c88f45135c6392d610425cc91572d70ec2e | 421122b951b8b32b3091b7623220195d8200e73d | 1f43db5a1 | [53284695849](https://github.com/auenkr/temporal-rs/actions/runs/53284695849) |

The base is the History tip in batch 20. The source changes evals, one workflow
and a note, no server code. Only the note changed after the tested commit. It
merges into the frozen batch 20 commit without conflicts.

## Checks for the combined candidate

`history-time` with `rebuild=true`, and once by default:

- 144 repairs. Only 136 are `TIME_REBUILD` lines in the log: 64 per writer and 8
  for options. The other 8 repair the two pending deliveries, twice each, once per
  database. They print nothing, so their evidence is that the delivery check
  after them passed.
- Eight `TIME_DELIVERY` lines, four per writer, equal for Go and Rust:
  - `deliverySuccess events=5 completions=1 parent=WorkflowExecutionCompleted`. The
    retry has a real delay of 32 seconds, less the inherited skipped time. Its
    first workflow task must not be scheduled early, and the parent gets one
    completion with attempt 2.
  - `deliveryExpiry events=2 completions=0 parent=WorkflowExecutionTimedOut`. The
    parent times out after 18 seconds, during the backoff, and its close policy
    terminates the child. Nothing more is delivered after the retry was due.

This closes the gap noted for batch 20, where rebuilt retry timers were not shown
to fire. It checks the persisted outcome, not how often an internal timer was
taken from the queue. A child that runs out of its own time is covered
separately by `clockRetryExpires`.

## Deferred

Offline handoff retries, `9c8960a91..98780c1a7`, until the undelivered retry and
the sticky timeout are explained. Details are in the batch 20 note.
