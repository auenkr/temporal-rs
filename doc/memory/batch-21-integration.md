# Batch 21 integration queue

Status on 2027-01-02: queued only. Nothing is integrated or tested as a
combination. Batch 20 is frozen at `5050b94b52c88c47cab1587bbdea95cbb5fbada7` and
must not take anything from here. See [batch-20-integration.md](batch-20-integration.md).

## Sources

| Source | Base | Tip | Tested at | Run |
|---|---|---|---|---|
| Child retry delivery, `t3/history-child-retry-delivery`, evals only, needs batch 20 | d9193c88f45135c6392d610425cc91572d70ec2e | 421122b951b8b32b3091b7623220195d8200e73d | 1f43db5a1 | [53284695849](https://github.com/auenkr/temporal-rs/actions/runs/53284695849) |
| DLQ workflow driver handoff, `t3/worker-dlq-driver-handoff`, tests and evals only, needs batch 20 | 030b391cdf40a8a94b25681e5c7cf0f38c72c6dc | 57f6be3cdf9380bd721f279490ce7aa015eea8bf | 57f6be3cd | [53285716022](https://github.com/auenkr/temporal-rs/actions/runs/53285716022) |
| Nexus lost responses, `t3/nexus-lost-response-recovery`, evals only, needs batch 20 | 2c6440e96455bb9f4f62263bbb80ed8876fbe279 | 1b8e30deb984fc56eae31bd9bf00358538436ed1 | 6cf0c2dfc | [53283644421](https://github.com/auenkr/temporal-rs/actions/runs/53283644421) |

The child retry base is the History tip in batch 20. That source changes evals, one workflow
and a note, no server code. Only the note changed after the tested commit. It
merges into the frozen batch 20 commit without conflicts.

The DLQ base is the DLQ tip in batch 20. That source changes Rust test modules,
evals, one workflow and a note, no production code. It also merges into the frozen
commit without conflicts, and the workflow keeps its manual trigger only. 
The Nexus base is the Nexus tip in batch 20. That source changes evals, one
workflow and a note, and only the note changed after the tested commit. It merges
into the frozen commit without conflicts. No two of the three sources share a file.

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

`worker-dlq-activities`, with a pinned driver, must pass everything listed for
batch 20 and eight driver handoffs: PostgreSQL and MySQL, both alternating orders
(`gr` and `rg`), each with a merge and a purge. Read from the artifact:

- `gr-` and `rg-` traces for both databases, 23 lines each, all four equal
- 92 process records in `workers.log`: 40 from batch 20's comparison, and ten for
  each merge and three for each purge here
- a final replay by the other language for each case, which makes no SQL call
- an empty `format.patch`

`history-direct-reapply` with `nexus_rejections=delivery-recovery`, next to batch
20's `delivery-conflict`, `delivery-backoff` and `delivery-recreate`, which it does
not replace. Four jobs (`go`, `frontend`, `matching`, `both`). In each job:

- 12 distinct `Nexus recovery verified` lines, 48 in total: two History
  directions, three outcomes, start and cancel. Each appears twice in the log
- 12 `Nexus callback Frontend=200 client=EOF` lines: the callback was committed
  and its response lost
- 12 `Nexus stale retry removed` lines with distinct runs, six per owner, 48 in
  total. This is the physical row in `timer_tasks`, read from SQL before the
  callback, after the restart and until it is gone
- 72 rejected replays, 288 in total. They are not logged. The fixture requires
  HTTP 404 for each of six per case and checks history and SQL after every one,
  so the evidence is the `verified` line of the case

## What the Nexus recovery shows

The mode sets `history.timerProcessorUpdateAckInterval` to one second. The stale
row goes away when the timer queue saves its checkpoint, so the run shows that it is
removed in the end, within 20 seconds after the observation window. It says nothing
about how long removal takes with the default interval. Only this mode changes the
setting.

History is killed after the callback has committed and is the only process killed.
A crash during the commit, concurrent deliveries, a failing Frontend and external
endpoints are not covered.

## What the DLQ driver handoff shows

Go and Rust take turns running the workflow side. After every new activity attempt
the process exits and the other language continues from a journal.

- The transcript is synthetic. A Python supervisor stores the attempts in SQL in a
  format of its own. It is not Temporal history, and no server hands it over. Go
  runs in the SDK test environment, Rust on a history built by the test. Server
  timers, task polling and sticky caches are not involved.
- Lost replies repeat writes. Each merge loses two enqueue replies, so messages 0,
  1 and 2 are each written three times and message 3 once: ten writes for four
  messages, while progress reports four. Nothing is deleted before an enqueue is
  confirmed, so no message is lost. This is the same in both languages.
- A purge deletes the three messages but reports zero processed, because the reply
  of the delete that removed them was lost.
- One supervisor and orderly exits are assumed. The write at the destination and
  the journal entry are separate transactions. A crash between them, two owners at
  once and exactly-once delivery are not covered.

## Deferred

Offline handoff retries, `9c8960a91..98780c1a7`, until the undelivered retry and
the sticky timeout are explained. Details are in the batch 20 note.
