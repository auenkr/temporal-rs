# Batch 21 integration queue

Status on 2027-01-02: queued only. Nothing is integrated or tested as a
combination. Batch 20 is frozen at `1d85ab790e720c250755d7950880e110693db78e` and
must not take anything from here. See [batch-20-integration.md](batch-20-integration.md).

## Sources

| Source | Base | Tip | Tested at | Run |
|---|---|---|---|---|
| Child retry delivery and bounded child cron, `t3/history-child-cron-clocks`, production Rust and evals, needs batch 20, contains 421122b95 (run [53284695849](https://github.com/auenkr/temporal-rs/actions/runs/53284695849)) | d9193c88f45135c6392d610425cc91572d70ec2e | 8273f783f3b0669c42bbb6a8d619e322d6a5194a | 3f72d67e9 | [53287012421](https://github.com/auenkr/temporal-rs/actions/runs/53287012421) |
| DLQ workflow driver handoff, `t3/worker-dlq-driver-handoff`, tests and evals only, needs batch 20 | 030b391cdf40a8a94b25681e5c7cf0f38c72c6dc | 57f6be3cdf9380bd721f279490ce7aa015eea8bf | 57f6be3cd | [53285716022](https://github.com/auenkr/temporal-rs/actions/runs/53285716022) |
| Nexus lost responses and concurrent callbacks, `t3/nexus-concurrent-callbacks`, evals only, needs batch 20, contains 1b8e30deb (run [53283644421](https://github.com/auenkr/temporal-rs/actions/runs/53283644421) at 6cf0c2dfc) | 2c6440e96455bb9f4f62263bbb80ed8876fbe279 | 10225779cac645ee8ae6ce87d90b66c8b4da328c | 452324168 | [53287413732](https://github.com/auenkr/temporal-rs/actions/runs/53287413732) |
| Timer-free parallel timeouts, `t3/low-timer-free-activity-retries`, production Rust and evals, needs batch 20 | 430cfe5808bbecc8dcf46663a45c6afa9d4d8253 | 0aefe340c7895180da85f7cfb477b97d87014c19 | c2b6d14ed, Go control c331af5d4 | [53285729958](https://github.com/auenkr/temporal-rs/actions/runs/53285729958), [53285664036](https://github.com/auenkr/temporal-rs/actions/runs/53285664036) |
| Parent-close controller loss, `t3/worker-parent-recovery`, evals only, needs batch 20 | e9a0d69d7307c861c71e95e83d4e6379261e6f9e | 680f10177e2d03002cfbf7a48745fa9cdbd6fdf7 | 083727029 | [53285774813](https://github.com/auenkr/temporal-rs/actions/runs/53285774813) |

The child clock base is the History tip in batch 20. Apply one delta from there, which
includes the earlier retry delivery tip. Up to 421122b95 it changes only evals. The cron
commit 3f72d67e9 also changes production Rust: `children.rs`, `mod.rs`, `start.rs` and
`time_skipping.rs` in `temporal-history/src/workflow/mutable_state`. Only the note changed
after the tested commit. Batch 20 has not touched these files since the base, so it
merges into the frozen commit without conflicts.

The DLQ base is the DLQ tip in batch 20. That source changes Rust test modules,
evals, one workflow and a note, no production code. It also merges into the frozen
commit without conflicts, and the workflow keeps its manual trigger only.

The Nexus base is the Nexus tip in batch 20. That source changes evals, one
workflow and a note, and only the note changed after the tested commit. It merges
into the frozen commit without conflicts. No two of the five sources share a file.

The timer-free base is the replication tip in batch 20. Only its note changed after
the tested commit. It also changes production Rust, in other files than the child
clocks, and conflicts with batch 20 in three hunks of
`temporal-history/src/engine/replication/state/remote.rs`. Batch 20 changed that file
after the base only through 1d85ab790, which ran rustfmt and removed one redundant
`..Default::default()` in a test. To resolve:

1. Take the whole file from 0aefe340c.
2. Remove the `..Default::default()` after `retry_state: state as i32,` in the
   `ActivityTaskTimedOutEventAttributes` of the `terminal_timeout` test again.
3. Apply the rustfmt patch from Actions. The source itself is not formatted.
4. Compare with batch 20 ignoring layout: only the changes of this source may remain.

Do not take the batch 20 side of a hunk, which would drop the new logic.

The parent-close base is the Worker tip in batch 20. That source changes Go test
files, one workflow and a note, no server code. After the tested commit it adds the
note and formatting. The formatted files equal the tested ones with the
`format.patch` of the run, which applied it before it compiled the tests. The one
conflict is the push trigger in `worker-parent-sequential.yml`, which batch 20
removed. Keep `workflow_dispatch` only and take the `gofmt` line that adds
`recovery`.

## Checks for the combined candidate

`history-time` with `rebuild=true`, and once by default:

- 164 repairs. Only 136 are `TIME_REBUILD` lines in the log: 64 per writer and 8
  for options. 8 repair the two pending deliveries, twice each, once per database.
  20 are cron, 10 per chain: three first runs twice after the replacement, and two
  pending successors twice when the first owner returns. These 28 print nothing.
  Each cron repair fails the run if history, parent, first run ID, offset or target
  changed, and the `TIME_DELIVERY` and `TIME_CRON` lines follow them.
- Ten `TIME_CRON` lines, five per chain (Go, Rust, Go and Rust, Go, Rust), equal:
  - `tickSuccess retry=false next=cron`, later `runs=2 parent=failed terminations=1`
  - `tickFailure retry=true next=cron`, later `runs=3 parent=failed terminations=1`.
    The retry comes before the next cron tick
  - `tickExpiry parent=timeout tasks=0`
  `parent=failed` is expected: the test terminates the child after its second tick.
- Eight `TIME_DELIVERY` lines, four per writer, equal for Go and Rust:
  - `deliverySuccess events=5 completions=1 parent=WorkflowExecutionCompleted`. The
    retry has a real delay of 32 seconds, less the inherited skipped time. Its
    first workflow task must not be scheduled early, and the parent gets one
    completion with attempt 2.
  - `deliveryExpiry events=2 completions=0 parent=WorkflowExecutionTimedOut`. The
    parent times out after 18 seconds, during the backoff, and its close policy
    terminates the child. Nothing more is delivered after the retry was due.

The source ran only with `rebuild=true`. The default mode was not run with the new Rust
code, so the combined run is its first and must pass. Full CI and the cron and child
evals of the regression list are needed as well, because child starts with a cron
schedule take changed checks.

Cron scope is local children in the same namespace with an inherited fast-forward
target that ends before the first tick. Offset-only cron, remote clocks, unbounded
retries and timed root cron are still rejected. Calendar and DST boundaries and expiry
of the child's own execution timeout are not covered.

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

`history-direct-reapply` with `nexus_rejections=delivery-concurrent`, as a separate
dispatch. The same four jobs (`go`, `frontend`, `matching`, `both`), each with both
History directions. Four callbacks with one valid token are released together: success,
failure, cancellation and one of them again. In each job:

- 12 distinct `Nexus concurrent verified` lines, 48 in total. Group the 48
  `Nexus contender` lines of the job by four: each race must have one HTTP 200 and
  three HTTP 404. In total 48 winners and 144 rejected requests.
  [nexus_races.py](batch-verification/nexus_races.py) checks this from the
  `reapply.trace` artifacts. Which outcome wins varies (20, 16 and 12 in the source
  run), so do not compare it
- 12 `Nexus stale retry removed` lines with distinct runs, 48 in total
- 72 replays after the takeover, 288 in total: HTTP 404 and unchanged history and SQL
  after each. Not logged
- No duplicate dispatch: polls past the retry deadline and on the retired and wrong
  namespace queues must stay empty. Also not logged. Both are proven by the
  `verified` line, which is printed only after all of them passed

`delivery-recovery` still has to run, because this mode reads every response before
it kills History. The source did not run the other delivery modes after it changed the
request helper they share, so the combined runs cover that as well.

`worker-parent-sequential`, with a pinned driver because it is not on main. It
replaces the batch 20 run of this workflow:

- `parent_routing`: six controller-loss cases, `go_go`, `go_rust` and `rust_go` with
  Go History and the same three with Rust History (`rh_`). Six passes and six equal
  traces of 28 lines. Each trace has ten `history held` lines, including `controller
  offline`, `recovered uncertain` and `five stale grants rejected`, then one release
  and one `single durable claim`
- In each case `controller-1.log` has epoch 1 and `controller-2.log` has epoch 2 with
  another PID. `handoff.json` ends with epoch 2, phase `closed` and one claim. Its
  `denied` count varies (7 or 8 in the source run), so do not compare it
- `parent_sequential`: the three retry regressions with Go History, `go_go`,
  `go_rust` and `rust_go`. Three passes and three equal traces of 23 lines. The retry
  runs after the Worker was replaced, `attempts=[2 1]`
- `parent_route_rejects_unscoped_or_mixed_batches` passes. Both `format.patch` files
  are empty. In the source run they were not

## What the controller loss shows

The controller is an eval process that answers the dispatch checks of History. It is
killed after the successor Worker is verified and before dispatch is authorized. The
replacement starts a new epoch in SQL, drops the old proof and needs a new handoff to
a fresh Worker process. The supervisor, History, Frontend, Matching and PostgreSQL
survive, and the supervisor supplies the process and canary observations.

Not covered: loss after the claim and before a durable signal, which can strand the
transfer, loss of the supervisor or database, network partitions and PID reuse. This is
not exactly-once delivery, and not a production feature. Rust History takes part only
with `eval-parent-routing`, Go through a fixture patch.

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
about how long removal takes with the default interval. Only `delivery-recovery` and
`delivery-concurrent` change the setting.

History is killed after the callback has committed and is the only process killed.
A crash during the commit, a failing Frontend and external endpoints are not covered.

The concurrent mode releases the last byte of four requests together, against one
History owner. This synchronizes the clients, not the server. It does not prove that the
requests entered History at the same moment, and it does not cover two owners.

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
