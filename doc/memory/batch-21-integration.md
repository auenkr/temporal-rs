# Batch 21 integration queue

Status on 2027-01-02: queued only. Nothing is integrated or tested as a
combination. Batch 20 is frozen at `1d85ab790e720c250755d7950880e110693db78e` and
must not take anything from here. See [batch-20-integration.md](batch-20-integration.md).

## Sources

| Source | Base | Tip | Tested at | Run |
|---|---|---|---|---|
| Child retry delivery, `t3/history-child-retry-delivery`, evals only, needs batch 20 | d9193c88f45135c6392d610425cc91572d70ec2e | 421122b951b8b32b3091b7623220195d8200e73d | 1f43db5a1 | [53284695849](https://github.com/auenkr/temporal-rs/actions/runs/53284695849) |
| DLQ workflow driver handoff, `t3/worker-dlq-driver-handoff`, tests and evals only, needs batch 20 | 030b391cdf40a8a94b25681e5c7cf0f38c72c6dc | 57f6be3cdf9380bd721f279490ce7aa015eea8bf | 57f6be3cd | [53285716022](https://github.com/auenkr/temporal-rs/actions/runs/53285716022) |
| Nexus lost responses, `t3/nexus-lost-response-recovery`, evals only, needs batch 20 | 2c6440e96455bb9f4f62263bbb80ed8876fbe279 | 1b8e30deb984fc56eae31bd9bf00358538436ed1 | 6cf0c2dfc | [53283644421](https://github.com/auenkr/temporal-rs/actions/runs/53283644421) |
| Timer-free parallel timeouts, `t3/low-timer-free-activity-retries`, production Rust and evals, needs batch 20 | 430cfe5808bbecc8dcf46663a45c6afa9d4d8253 | 0aefe340c7895180da85f7cfb477b97d87014c19 | c2b6d14ed, Go control c331af5d4 | [53285729958](https://github.com/auenkr/temporal-rs/actions/runs/53285729958), [53285664036](https://github.com/auenkr/temporal-rs/actions/runs/53285664036) |

The child retry base is the History tip in batch 20. That source changes evals, one workflow
and a note, no server code. Only the note changed after the tested commit. It
merges into the frozen batch 20 commit without conflicts.

The DLQ base is the DLQ tip in batch 20. That source changes Rust test modules,
evals, one workflow and a note, no production code. It also merges into the frozen
commit without conflicts, and the workflow keeps its manual trigger only.

The Nexus base is the Nexus tip in batch 20. That source changes evals, one
workflow and a note, and only the note changed after the tested commit. It merges
into the frozen commit without conflicts. No two of the four sources share a file.

The timer-free base is the replication tip in batch 20. Only its note changed after
the tested commit. It is the only source here that changes production Rust, and the
only one that conflicts with batch 20: three hunks in
`temporal-history/src/engine/replication/state/remote.rs`. Batch 20 changed that file
after the base only through 1d85ab790, which ran rustfmt and removed one redundant
`..Default::default()` in a test. To resolve:

1. Take the whole file from 0aefe340c.
2. Remove the `..Default::default()` after `retry_state: state as i32,` in the
   `ActivityTaskTimedOutEventAttributes` of the `terminal_timeout` test again.
3. Apply the rustfmt patch from Actions. The source itself is not formatted.
4. Compare with batch 20 ignoring layout: only the changes of this source may remain.

Do not take the batch 20 side of a hunk, which would drop the new logic.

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

`history-raw-terminal` with the unequal readiness selection that batch 20 uses, ending
in `n64wavedlshapeworkp-2to4`, for Rust across Rust
(`swap-rust-cross-rust-source`) and its Go control (`swap-go-go-source`):

- 87/87 before and after reconnect in both
- `timer-free-completed` (probes 23 and 85, 17 events) and `timer-free-failed`
  (probes 24 and 86, 26 events): six attempt lines and four `duplicate unchanged`
  lines each, and two `timer-free trigger succeeded on attempt two` lines
- The earlier controls in the same run: `parallel-timeouts`, `buffered-timeouts`,
  `completed-timeouts`, `failed-timeouts`, `drained-completed` and `drained-failed`,
  with the same six and four lines each
- Nine `delayed_cancel_` tests in the Rust receiver job. Batch 20 has eight. One is
  new and `delayed_cancel_parallel_timeout_...` is renamed

These replace the batch 20 runs of the two selections. Full CI and the other
replication checks of batch 20 run again, because completed histories with several
activities and no timer now pass through the changed selection.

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

## What the timer-free recovery shows

Batch 20 rejects these histories: it selects the drained replay only if the workflow
used a user timer. Now several scheduled activities are enough. A completed history
without a timeout event still goes to the ordinary activity validator. Successful
siblings may use any attempt that their retry policy allows, and heartbeat timeouts
may have no details.

Scope is forced delayed standalone roots with sequential owners. Linked runs,
concurrent owners, arbitrary failure chains and explicitly empty payload lists are
not covered. Raw history keeps only the last failure, so the source fixture checks
the earlier attempts.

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
