# Batch 20 integration queue

Status on 2027-01-02: fully verified, see [Result](#result). Frozen at `1d85ab790e720c250755d7950880e110693db78e` on
`wip/combined-58960e410`, with the ten sources below. Not promoted. It starts at
main `58960e410cbeb1bcd4de0f4abb5f7cc8ba81d386` (batch 19, promoted). Later work
goes to the next batch. Only fixes for failures found in verification may change
this commit.

## Integration branch

| Commit | Content |
|---|---|
| 476ea7dc9 | Replication |
| 152864062 | Nexus |
| 9572ad77f | Archival |
| c831d225e | History rebuild and live child clocks |
| 44522a689 | Signals with completion callbacks |
| 2d32cd52d | Worker |
| 5196ec910 | Worker DLQ |
| 35c7196f5 | Standby restart wait |
| 1b0828900 | Scheduler starts without a target |
| e58b1dbcf | Elasticsearch protection, with the push filter conflict resolved as below |
| 08f4e3147 | The four new Worker workflows run on manual triggers only |
| 59671c28e | DLQ process replacement, `555119e64..030b391cd`, tests and evals only |
| f8a846138 | Child retry clocks, `f0fb49a46..d9193c88f` |
| e1aee4d1e | Drained parallel terminal replay, `9b108d824..430cfe580` |
| 5050b94b5 | Parent-close routing with Rust History, `1108556bc..e9a0d69d7`, behind `eval-parent-routing` |
| 1d85ab790 | Preflight fix: rustfmt for `replication/state/remote.rs`, three redundant `..Default::default()` removed from tests |

Apart from the resolved conflict, the tree at e58b1dbcf equals the trial merge.
The first final-tip preflight, run 53285709616 at 5050b94b5, failed. Audit and
evals passed. `lint`, `features` and `scheduler` stopped on three Clippy
`needless_update` errors in `temporal-history` tests, and `lint` also found
unformatted code. 1d85ab790 fixes both and changes no production logic. Run
53287471881 on `wip/preflight-1d85ab790` repeated the whole preflight, pinned to
that commit, and passed all five jobs.

Full verification of 1d85ab790 took 73 runs. The 65
dispatched ones are in [batch-20.list](batch-verification/batch-20.list), all run IDs
in [batch-20.ids](batch-verification/batch-20.ids). The other eight come from pinned
drivers: `wip/focused-batch20` 0b32466ba, `wip/ignored-batch20` a6550685b and
`wip/worker-batch20` c284b4bd6. The refs `wip/tmp-b20-1` to `-6` point at the
candidate, so that runs of one concurrency group do not cancel each other.

Three earlier preflights (53284154460, 53284426072, 53284578070)
were cancelled when the branch moved on. In the last one the audit and the feature
Clippy jobs had already passed at f8a846138.

## Result

All 73 runs succeeded on their first attempt: 274 jobs passed and 58 were skipped
by their conditions.

* [Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53290520984): 2294 tests passed, 0 failed, 130 ignored.
* All 130 ignored executions (128 distinct tests) ran and passed.
  [ignored-tests.tsv](ignored-tests.tsv) has the run for each. Two are new:
  `legacy_ramp::tests::compare_go_ramp` and `dlq::tests::comparison::replacement::sql_child`.
  Six tests are child processes whose output is not in the log. Their parents passed:
  `TestBacklogInterop`, the 32 cases of `ledger.py`, `TestLookupReplay`,
  `TestHistoryRetentionLive`, `TestWaitReplicationLive` and `TestWatermarksLive`.
* Early terminal resend: [Rust receiver](https://github.com/auenkr/temporal-rs/actions/runs/53290543757) and [Go control](https://github.com/auenkr/temporal-rs/actions/runs/53290543715)
  each reached 87/87 before and after reconnect, with six attempt lines and four
  `duplicate unchanged` lines for each of the six kinds. The Rust job ran eight `delayed_cancel_` tests.
* Nexus callbacks: [conflict](https://github.com/auenkr/temporal-rs/actions/runs/53290545434) 48 cases, [backoff](https://github.com/auenkr/temporal-rs/actions/runs/53290545825) 24 cases,
  [recreate](https://github.com/auenkr/temporal-rs/actions/runs/53290546271) 12 cases in each of its two jobs (default and strict).
* [Time skipping with rebuild](https://github.com/auenkr/temporal-rs/actions/runs/53290546546): 136 repairs, 40 of them child retries.
  [Default mode](https://github.com/auenkr/temporal-rs/actions/runs/53290546561) passed too.
* [Namespace bootstrap](https://github.com/auenkr/temporal-rs/actions/runs/53290544630): both writers and `bootstrap-pair` passed.
* [Planned handoffs and drains](https://github.com/auenkr/temporal-rs/actions/runs/53290520440): 69 jobs, among them 12 handoffs,
  10 sequential, 20 with running activities and 20 with due retries.
* [Cassandra ring, lost replies, Worker and namespace deletion](https://github.com/auenkr/temporal-rs/actions/runs/53290528972): 26 jobs.
  [Cassandra combined processes](https://github.com/auenkr/temporal-rs/actions/runs/53290526729): 11 jobs.
* [Elasticsearch](https://github.com/auenkr/temporal-rs/actions/runs/53290520182): all 21 jobs. [History import](https://github.com/auenkr/temporal-rs/actions/runs/53290547482): four orders and `verify-import`.
* [History readiness](https://github.com/auenkr/temporal-rs/actions/runs/53290520257): the standby restart waited four times, as intended.
  [With offline_stamps](https://github.com/auenkr/temporal-rs/actions/runs/53290543549) passed. [Live markers](https://github.com/auenkr/temporal-rs/actions/runs/53290521335) passed for standby and both.
* [DLQ](https://github.com/auenkr/temporal-rs/actions/runs/53290520684): Go and Rust traces of 42 equal lines, four equal SQL traces of
  27 lines, 24 waits at or above their minimum, and 40 distinct processes.
* [Parent close](https://github.com/auenkr/temporal-rs/actions/runs/53290520714): six equal routing traces and three equal retry traces.
  [Parent queue composition](https://github.com/auenkr/temporal-rs/actions/runs/53290520733): Go and Rust output is equal.
  [Registration and build audit](https://github.com/auenkr/temporal-rs/actions/runs/53290520695) passed.
* Scheduler and callback scenarios, [S3 restart](https://github.com/auenkr/temporal-rs/actions/runs/53290520692): all passed.
* Every `format.patch` is empty.

No log contains a failed test or an Actions error. All but one record the candidate
SHA. The exception is the `sdk` job of Worker compatibility, which has no checkout,
as in batch 19. The runs have 108 artifacts (1.92 GB): all match the SHA-256
digests GitHub reports.

### Remaining limits

* After a time skip, neither main nor this batch rewrites the timer for the
  execution timeout of a whole chain. The first batch 21 source fixes that.
* `evals/internal/scenarios/scheduler_missing_target.go` and
  `scheduler-registration-lookup.md` still say that Rust cannot signal workflows
  with callbacks. This batch fixes that (`44522a689`), so both remarks are stale.
* The offline handoff source stays deferred, see below.

## Sources

Take one delta per row. Each tip contains the earlier tips named in its row, so
do not apply those again. Commits after the tested one change only notes or
formatting.

| Source | Base | Tip | Tested at | Run |
|---|---|---|---|---|
| Replication retries and parallel timeouts, contains 7161a4548, 9939759bc, da4209919, 51e15683c and 9b108d824 (runs 53280526660, 53280276880) | 5e5ea49fb | 430cfe5808bbecc8dcf46663a45c6afa9d4d8253 | 1876f604d, Go control befaf4da0 | 53283396931, 53283140567 |
| Nexus endpoint fallback and callbacks, contains bf3384c27, a0224fe8c and 70177dbc3 | 5e5ea49fb | 2c6440e96455bb9f4f62263bbb80ed8876fbe279 | 2a62d5444 | 53275325769, 53279303567 |
| Archival across resets, contains 5ddccd4d2 | 5e5ea49fb | 7ceb0d77b5598cb9eb410db4125a5fb0d46a0a62 | 5a3b255eb | 53261233246 |
| History rebuild, live child clocks and child retries, contains 52594c3d9 and f0fb49a46 (run 53263906326) | 5e5ea49fb | d9193c88f45135c6392d610425cc91572d70ec2e | 9a4114721 | 53282373106 |
| Signals on workflows with completion callbacks | 5e5ea49fb | 1564b380032046149bd3fe4c8ae0e8153c61b69a | fc3067e87 | 53271985230 |
| Worker registration, parent close and its routing, contains 9e418d062, 6029d87b7, ba63d0b2b and 1108556bc (run 53275663486) | 5e5ea49fb | e9a0d69d7307c861c71e95e83d4e6379261e6f9e | e5baa7965 | 53280726255, 53280726202 |
| Elasticsearch deletion protection with its follow-up | 5ea5b7447 | 3150980c163a2ca3de31c7092d4dde056362c4a2 | be4ad93e6 | 53259358676 |
| Scheduler starts without a target, evals only, apply on batch 19 | ba504ab95 | df3cebcb0fe763d4fe90b1bf38b550256f807065 | 400a2a52d | 53264866937, 53275172206, 53275175126, 53275177808, 53264867948 |
| Worker DLQ activities, routing and process replacement, contains cd488186f and 555119e64 (run 53279926344), apply after the Worker source | 6029d87b7 | 030b391cdf40a8a94b25681e5c7cf0f38c72c6dc | 7e2f58b4b | 53282392799 |
| Standby restart wait, evals only, apply on batch 19 | 58960e410 | 3ac0fe6216943cd6c2adf7600838266e845b7fb8 | 86df9fe03, a8c139768, 4f3a52252 | 53273821165, 53273853805, 53276684476 |

A trial merge of all ten on the batch 19 candidate has one conflict: the push
filter in `elasticsearch-keys.yml`. Keep the `branches` line of main and take
everything else from the source. `services/history/background.rs` is changed by
both the Nexus and the Elasticsearch source, in separate places.

## History clocks and callback signals

Both sources start at main and share no file with each other, with batch 19 or
with any other source here.

- Child clocks: Rust now passes a parent's skipped time to a local child, which
  it did not do before, and keeps the child's own clock when the child is
  retried. Still refused as not ported: retry policies without a maximum number
  of attempts, cron and delayed starts on such children, unbounded enabled
  clocks, and children in another namespace. A parent with a skipped clock therefore fails those
  commands. Lost transfer replies and forced duplicate delivery are not tested.
- Child retries: the 40 repairs show that the pending timers are rebuilt with the
  right type, run and deadline. They do not show delivery: nothing waits for a
  rebuilt timer to fire. A pending retry has two backoff timers after a repair,
  because the full refresh and the timeout restart each write one. Go's handler
  is expected to ignore the later one, but no run delivers both.
- Callback signals: Rust accepted no signal on a running workflow with completion
  callbacks (`Unimplemented`). It now validates the callbacks and leaves them on
  standby until the workflow closes. The source changed the fixture that
  `callback_retry`, `callback_multi`, `callback_timer` and `callback_start`
  share, but ran only `callback_handoff`.

## Early Nexus callbacks

Rust now puts the operation token and the legacy operation ID into the failure
when an unsuccessful callback arrives before the operation has started, as Go
does. Before, both were missing from that event. Concurrent callbacks, process
crashes, TLS, denied authorization and external URLs are not tested.

## Parallel timeouts and standby restarts

- Parallel timeouts: Rust now imports delayed LOW history in which several
  activities time out together on their second attempt. Before, import stalled at
  16/25 without an unsafe ACK. Covered for standalone root workflows that were
  canceled, completed or failed, with a queued activity left over and heartbeat
  timeouts that carry details. Attempts go up to two, or three for a heartbeat
  timeout in completed and failed workflows. Completed and failed workflows with
  no activity left (drained) are covered too, with four and five heartbeat
  attempts. They need a user timer that has fired: without one, drained parallel
  timeouts are not shown to recover. Linked runs, other retry depths, heartbeat
  timeouts without details and concurrent owners are not compared.
- Standby wait: the range changes two eval files and a note, no server code. The
  three tested commits have the same eval files as the tip. Two of them, a8c139768
  and 4f3a52252, also add one workflow each, which the range leaves out. Run
  53273853805 took its Rust History from 58960e410, so rerun it with every binary
  built from the combined candidate.

## Scheduler starts without a target

Apply this after batch 19, which holds the base ba504ab95. Batch 19 is its only
file overlap, and every file it changes has the same content at ba504ab95 and at
the frozen candidate.

This is for evals only. The server code needs the feature `eval-scheduler-chain`,
and the permits also need `EVALS_SCHEDULER_PERMIT=1` and a schedule named
`chain-buffer-fresh-*`. Production registration stays disabled.

It differs from Go on purpose. Rust sends a start that has no target only if its
own permit proves that nobody sent it before. Otherwise the start stays pending.
Go sends it, and in the comparison created second runs for deleted and expired
targets. So a return to Go is safe only once no start is pending, and nothing in
production enforces that. The cost in Rust is progress: after a short Frontend
outage a start can stay pending, and no tool resolves it.

The source was tested without the callback signal fix 1564b3800. Its scenario
closes workflows through workflow tasks because Rust refused those signals. The
fix makes that remark in the scenario and its note out of date.

## Parent-close routing

The step from 9e418d062 to 1108556bc changes only evals, a workflow and a note.
It holds Go History's parent-close request until the old Worker has exited and
the new one has answered. This is a planned replacement run by one controller.
It adds no production routing or ownership fence, and a test overlay replaces
the system namespace in Go History. The Worker source does not contain the DLQ
source. Both fork from 6029d87b7 and change no file in common after it.

The step from 1108556bc to e9a0d69d7 repeats the comparison with Rust History.
Its tip differs from the tested commit by a note and by the formatting patch that
run 53280726255 applied before it compiled. All six routing traces are identical,
and so are the three pending retry traces, which use Go History only. Four files
are shared with other sources, in separate places. Only the push filter
conflicted.

This is an evaluation controller, not routing for production:

- All new server code is behind `eval-parent-routing`. Ordinary builds keep
  sending to the system namespace.
- A server built with the feature starts only on loopback, with a local cluster
  and one of three named PostgreSQL fixture databases, and never falls back to the
  shared route. The build also loses one reply on purpose after a termination has
  committed. It must never be deployed.
- One controller alone decides when the old Worker is gone and the new one is
  ready. Neither History service can check that itself. Its decision can be stale
  by the time the signal is sent.
- The gate accepts one slot and one batch shape: two children, one terminated and
  one asked to cancel. Several slots, other namespaces or clusters, long outages,
  loss of the controller and crashes are not tested. Production needs durable
  ownership and fencing at dispatch and at task consumption.

## Worker DLQ activities

The source forked from the Worker source at 6029d87b7, so its base is that
commit and not main. It shares no file with the other sources, parent close
included. It adds `dlq::register_scoped` and `dlq::register_routed`, which
nothing in production calls yet: they start no poller and the existing
registrations keep working. `register_routed` requires the target to be the local
cluster and the source to have an Admin route, or it refuses to register. One change does affect those
registrations. `ReadTasks` now decodes its page token by payload encoding as Go
does, and rejects malformed or unsupported encodings before it calls History.

The in-memory comparison uses synthetic services and rebuilds Workers between
attempts. It does not cover a live queue or authorization and ownership fencing.

The step from 555119e64 to 030b391cd adds a second comparison on PostgreSQL and
MySQL. Every activity attempt runs in a new process that exits before the next
one starts, for a merge and for a standalone purge. It waits out the retry delays
for real. In run 53282392799 the four traces were identical and all 24 waits met
their minimum (100 and 120 ms for writes, 100 and 200 ms for deletes), at most
1 ms over. It measures waits in the test driver, not in a server. The workflow
side stays alive, no process is killed in the middle of a transaction, and no
live queue or server takes part.

`sql_replacement` returns without doing anything when `DLQ_ENGINE` is unset. Its
pass in full CI therefore proves nothing; only the workflow run counts.

### Lost replies write tasks twice

This is the same in Go and Rust. Merging is at least once, not exactly once:

- If a write commits but its reply is lost, the retry sends the whole page again,
  to shards that had already confirmed it too. In the comparison, both shards
  commit and one reply is lost, so tasks 0, 1 and 2 are each written twice.
- Messages are deleted from the DLQ only after the whole page is confirmed, so a
  lost write reply does not lose tasks.
- If a delete commits but its reply is lost, the repeated delete removes nothing
  and the merge continues. Task 3, on the next page, is written once.
- If a shard fails for good, nothing is deleted and no progress is counted, but
  another shard may already have its tasks. Merging again writes those twice.
- Reported progress counts messages read, not writes, so it hides duplicates.

Nothing here removes duplicates. Whatever processes the tasks must tolerate them.

## Deferred: retries during an offline handoff

Do not integrate 9c8960a91..98780c1a7a1191a9a93258e4b59c155f25941ba2 from
`wip/jan02-handoff-offline-retries` yet. Its final run 53260068030 passed all 20
offline jobs and its regular CI 53270258355 passed, but two earlier failures are
not explained well enough:

- Run 53249722351: one retry was never delivered. The note suspects that Go
  Matching gave up after 1 s while Go History still recorded the start. This is
  a hypothesis until a trace or a targeted test confirms it.
- Run 53254413724: a sticky workflow task timed out without being started, after
  Matching moved to Rust. A slow Rust dispatch is not ruled out. The fixture now
  accepts such timeouts for live runs, so a later pass does not show that the
  cause is gone.

Before integration, diagnose both and decide whether the fixture should keep
accepting the timeout. Batch 19 already holds the earlier range
5255314c7..9c8960a91. Main has an equivalent Frontend fix in 1e81e48e2, so drop
this range's server code, including the uses of `retrying_history` and
`retrying_matching` that merge without a conflict. Its unit test
`polls_outlast_a_replacement` can stay.

## Elasticsearch protection

The source branch left main at 52050a59d, so use 5ea5b7447 as the base. Its
content up to there is already on main, including the shared first startup of
3228c4511. The delta 5ea5b7447..3150980c1 holds the first protection (up to
cc0ba8899) and the follow-up (cc0ba8899..3150980c1), and no startup file. Never
take the first part alone: it dropped delayed writes of workflows that exist.
In the `count` outage all 1,006 new workflows then needed a refresh.

### Where Rust differs from Go on purpose

Go lets a delayed bulk write bring back a deleted visibility record once
Elasticsearch has forgotten the deletion (`index.gc_deletes`, 60 s by default).
Rust sends a write that was confirmed more than 30 s ago only if its document
still exists, or if History proves that the exact run exists and that the shard
has not changed owner since. Otherwise it drops the write. The workflow and its
history are not affected in either language. Comparisons assert each language's
behavior separately, so these cases are not parity results.

### What still needs a refresh

- Rust writes that a full bulk worker had not taken when the mode changed from
  `dual` to `off`: 5 or 6 of 1,006 in `count`, 6 or 7 of 41 in `bytes`. Go
  needed none, but its tasks stay blocked and its History does not stop.
- A run that the store never had, if the shard moved or was loaded again, or if
  the process stopped after the task had ended.
- A write that the store refuses on its own with 400 or 413, if the mode then
  excludes that store.
- To refresh, use `tdbg workflow refresh-tasks` (History `RefreshWorkflowTasks`)
  while in `dual`. If it returns NotFound, the
  workflow is gone: remove the record with admin `DeleteWorkflowExecution`.

While a Go History can still run, raise `index.gc_deletes` above the longest
expected outage. Rust does not remove records that Go has already brought back.
Multi-node clusters with lagging replicas are not tested. See
[elasticsearch-keys.md](elasticsearch-keys.md), which the source updates.

## Checks for the combined candidate

- `history-raw-terminal` with the unequal readiness case of the replication
  source, and its Go control. Each must reach 87/87 before and after
  reconnect. Both must cover the queued-sibling cases `parallel-timeouts` and
  `buffered-timeouts` (canceled), `completed-timeouts` and `failed-timeouts`, and
  the cases `drained-completed` and `drained-failed`: six attempt lines and four
  `duplicate unchanged` lines each. The Rust receiver job also runs eight
  `delayed_cancel_` tests
- Live markers (standby and both), with a pinned driver
- `namespace-smoke` with `global_restore=true` and `frontend_bootstrap=true`. The
  `bootstrap-pair` job must succeed. `history-readiness` always skips it
- `history-direct-reapply` with `delivery-conflict`: 48 cases, callbacks that
  arrive during start or cancellation backoff, then an identical and two
  conflicting replays. Each of the four jobs must report 12 distinct
  `Nexus conflict verified` cases
- `history-direct-reapply` with `delivery-backoff`: 24 cases, failed, canceled and
  successful callbacks in both handoff directions for four peer pairings. Each
  of the four jobs must print six `Nexus backoff verified` lines
- `history-direct-reapply` with `delivery-recreate`, default and strict. Its last
  run was at 3f5f4bb4f, before later commits changed helpers that it shares
- `s3-direct-restart`: nested, reset (sibling control) and restart. Push trigger
  only, so it needs a pinned driver
- `history-time` with `rebuild=true`: 136 repairs, 64 per writer and 8 for
  options. 40 of them are child retries: 8 each for `clockRetryPending`,
  `clockRetryPending-next`, `clockRetryElapsed`, `clockRetryElapsed-next` and
  `clockRetryExpires`. Count them in the log.
  Also by default, which the source did not rerun after its fixture changes
- Evals with `iterations=1 frontend=go history=rust matching=go worker=go` for
  `callback_handoff` (nine selections, 18 workflow runs), `callback_retry`,
  `callback_multi`, `callback_timer` and `callback_start`
- Evals with `iterations=1` for `scheduler_missing_target`,
  `scheduler_claim_go_target` (two jobs), `scheduler_closed_target` and
  `scheduler_handoff_ready`, with the callback signal fix applied
- Scheduler preflight with and without `eval-scheduler-chain`: format, go vet,
  Clippy, server check, fixture tests and History tests
- `worker-parent-sequential`, both jobs: `parent_sequential` (retry) and
  `parent_routing`. Each compares Go to Go, Go to Rust and Rust to Go, so six
  passes are needed, with every trace equal to its Go to Go control
- `worker-parent-sequential`: `parent_routing` with six passes (Go and Rust
  History, each with go_go, go_rust and rust_go) and six equal traces, and
  `parent_sequential` with three pending retry passes and three equal traces. Its
  Rust scope test must pass and `format.patch` must be empty
- `history-import`: all four orders and `verify-import`, because the source
  changes the features of `temporal-history`
- Clippy on all targets with `eval-parent-routing`, for `temporal-server`,
  `temporal-history` and `temporal-worker`, and the ordinary builds without it
- `worker-readiness`, `worker-parent-composition` and `worker-parent-sequential`.
  Not on main, so they need pinned drivers
- `worker-dlq-activities`: pinned Go trace against the Rust trace, all 11 Rust DLQ
  tests and library Clippy. Check that both traces have 42 lines: the job compares
  them but does not check their length. Not on main, so it needs a pinned driver. The job formats the
  code before testing, so also check that its `format.patch` is empty. Run the
  `worker-readiness` audit with this source applied
- The same `worker-dlq-activities` run must also pass the process replacement on
  both databases: `go-` and `rust-` traces of 27 lines each for PostgreSQL and
  MySQL, all four equal, 24 waits at or above their minimum, and 40 distinct
  process records in `workers.log`. The line counts, waits and records have to be
  read from the artifact.
- Ignored tests: `dlq::tests::comparison::replacement::sql_child` is new. It is a
  child process, and its evidence is this workflow.
- `elasticsearch-keys`: all 21 jobs, including `reuse`, `bounded`, `unseen` and
  `partial`
- `history-readiness` by default and with `offline_stamps=true`. The source ran
  the default at 99750c1c4, before its last formatting and fixture changes
- Preflight, full CI and all ignored tests, including the new
  `legacy_ramp::tests::compare_go_ramp`

## Known fixture weakness

A pinned Go server that restarts within 20 s of its peers stopping still finds
them in the membership table. Its first join then fails. Go retries only within
one minute, so a first join longer than that ends the process. This failed two
batch 19 jobs before any check of the candidate (66 s and 77 s, against 32 to
42 s in passing runs). The standby restart wait above addresses this for the native
standby and live marker fixtures. It has not been checked for other fixtures.
