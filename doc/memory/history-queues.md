# M2 history queues

The queue and scheduler foundations from fc1b4c4 merge with shared startup a005f50.
Wrap the rate limiter with NamespaceStateGate so every submission, including busy workflow
retries, checks current namespace state before consuming capacity. Unknown namespaces pass
through. Only retention, transfer deletion and close with delete-after-close bypass deletion.
Visibility deletion is a separate task and has no exemption.

ActiveStandbyExecutor takes a workflow-key lookup because Go routes by workflow ID. Resolve
the cluster again on execution even after assigning priority. A missing entry means active.
The synchronous callbacks need a cached registry view. Do not block a Tokio worker on by_id.
The shared priority fixture in evals/internal/historyqueues exercises Go's real assigner and
Rust's task_priority, including an unknown wire number.

Recovered f84cfa2 adds QueuedTask, DLQ rules and persistence, and registry routing. The
executor returns metric tags and active status alongside the result. Scheduling uses cached
lookup while execution can await the registry. This foundation preceded the readers and checkpoints below,
category executors, namespace cache wiring, discard metrics and startup integration. The Go
passive replication test hook is not implemented.

## M3 and M6 integration

The follow-up combines the M3 controller (c5d16f5) with the M6 integration through
807938a. M3's Category and DataBlob are now the History types too. Pass serialized tasks
directly to the DLQ manager and use the category fields. M6's WorkflowEngineFactory in
be14775 wraps an Arc<dyn EngineFactory> in its queues field. Supply QueueEngineFactory
there. Its closure builds a map of QueueOptions per shard. Each category needs its own
monitor and rescheduler. The host must start the shared scheduler before creating shards
and stop it after all shards stop. Only register categories with real executors.

M3 creates the engine before acquisition and then calls notify_all_queues. Wait for the
first notification before consulting the high watermark. A timer query widens the end by
one millisecond and clears both task IDs, then checks the decoded keys against the exact
half-open range. Reader shrink retains the earliest pending or unloaded key. A failed
checkpoint leaves the completion count for the next attempt. Shutdown cancels pending
executables and releases the shard. It can replay uncheckpointed work on restart.

The priority and acknowledgement files in evals/internal/historyqueues are shared
expectations checked by independent Go and Rust tests. The acknowledgement fixture covers
two readers, half-open ranges, gaps and the exclusive high watermark. Rust also tries both
checkpoint encodings. This is not a cross-language persisted-store round trip. The shard
retry test uses an in-memory store and an executor that fails once. The history-compat
workflow compares mutable-state traces. The default service eval compares two Go servers.

Scheduled lookahead, reader rate limits, lower pending limits for later readers and slice
mitigation are not ported. Replication needs its own path. See "Checkpoints" for deletion
and cadence.

## Timer and visibility execution

The production branch worker/m2-history-background is based on M6 3e11968 and includes
the b47d766 startup fixture. Retire the earlier worker/m2-timer-visibility experiment
which includes an unrelated HTTP/2 override. M6 owns all Matching dispatch. The timer
executor checks event, stamp, attempt, version and start state under the run lease. A
timeout and the next transfer task are persisted together. M6 then submits it through
Shared.matching(). An obsolete timeout completes without another dispatch.

History opens the configured SQL visibility manager with the cluster metadata and
namespace search attribute mappers. Start, upsert and close copy the workflow fields
under the lease and release it before the visibility RPC. The task ID orders writes.
See "Queue executors" for the kinds that are ported.

Run the workflow_timeout_visibility Evals scenario with history=rust and the other
three Go services. An isolated queue ensures the first poll goes unanswered. The
scenario checks running visibility, a second delivery at attempt two, a single timeout,
then close time and eight history events in the visibility row.

## Restart and continuation comparisons

Run 51519111797 on e8804b9 passed workflow_timeout_restart once for Go and
twice for Rust History. Each new owner recovered the absent visibility row
after a forced process exit. Replaying the original request returned start
event 3. A competing request returned TaskAlreadyStarted. Attempt two
succeeded after the expired completion was rejected. Closed visibility showed
eight events. The Go-created execution had one CHASM node, while Rust created
zero in this comparison. That discrepancy was unchanged across restart.

The continuation branch uses M6 be6c276. Write::ContinueAsNew submits both
event batches, the closed predecessor mutation and the successor snapshot in
one UpdateCurrent. The new run is loaded from storage under its own lease.
The focused Actions comparison observes transaction IDs on executions and
current_executions in fresh PostgreSQL databases. Each of two pointer changes
must share a transaction with the corresponding update and insert. The
original SDK assertions still check result, latest run and first-run status.

Runs 51524767544 and 51525068146 failed on Rust with "namespace ... has to be
loaded before this operation". The successor closes its snapshot in the
transaction of the previous run, but start_transaction only loads namespaces
for the previous run. next_run_in_chain now copies them, as rebuild.rs did.
The unit test missed this because its helper provided the namespace by hand.
Do not provide state in a test helper that the engine never provides.

DescribeWorkflowExecution covers core run fields and pending activities,
children and workflow tasks. It leaves these fields empty without an error:
callbacks, Nexus operations, request ID infos, versioning and build ID fields,
workflow and activity pause info, reset run ID and last reset time, external
payload sizes, time skipping info and the propagated Nexus context. Memo and
search attributes come from mutable state only. Go falls back to visibility.

## Queue executors

Every category that a shard persists has a queue: transfer, timer, visibility,
outbound, and archival if the static configuration enables it. Before, outbound
and archival tasks had no reader and stayed in the table without a word.
services/history/queues.rs builds them, and services/history/schedulers.rs the schedulers
of the host. As in Go, namespaces and priorities share the workers of a category by weight,
a contended workflow can get its own queue, and each shard has a rate limit (both off by
default) in front. Tasks of deleted namespaces are dropped there for transfer, timer and
outbound. Outbound has workers, a rate limit and a circuit breaker per task group, namespace
and destination. An executor reports TaskError::DestinationDown to count against the breaker;
the rest of the queue only sees its source.

A kind without code fails with Error::NotPorted. That is a terminal error: the
first attempt goes to the dead letter queue, so it neither holds a pending slot
nor stops the checkpoint. A Go server or tdbg can merge it back. Go does the
same for unknown timer and outbound kinds. For unknown transfer and visibility
kinds Go returns an internal error, which reaches the DLQ after 70 attempts.
Go drops terminal tasks if history.TaskDLQEnabled is off. Rust still writes
unported ones then, because dropping them would lose work a Go server can do.
Never return DependencyNotCompleted or Retry for a kind without code: those are
retried for ever and fill the pending limit.

Ported: workflow, activity, start child, close (with deletion), cancel, signal
delete and release limiter transfers; workflow task, activity, run and execution timeouts, workflow
backoff, activity retry, user timers and retention; all visibility kinds; the
retention step of archival; speculative workflow task timeouts.

Not ported, so they go to the DLQ:
- ResetWorkflow uses the shared reset engine. Unsupported replay paths are
  preserved for redrive. Standby skips both reset and limiter release transfers.
- TimeSkippingFastForward: Rust refuses to load a run with time skipping at all.
- StateMachineTimer, StateMachineOutbound, ChasmMemoryTimer and CHASM tasks other than Nexus
  callbacks of workflows. A standby cluster has no executor for those either. M1 adds the rest.
- ArchiveExecution, if the namespace really archives: Rust has no archivers. The
  run then stays, instead of being deleted without an archive.

Sessions: engine/session.rs binds a run to the worker that starts a workflow task.
Matching answers StickyWorkerUnavailable when the worker of a sticky queue is gone.
services/history/dispatch.rs then sends the task to the normal queue, or ends the binding
of a multi-session worker; its activities wait until a workflow task binds the run again.
Without sticky attributes in a completed workflow task, the run now leaves its sticky queue.

Worker commands: services/history/worker_commands.rs sends them to the control queue of the
worker as a Nexus task. Rust creates them when a run closes and when a workflow cancels an
activity that a worker runs. Only errors of the transport are tried again.

Workflow rules: workflow/rules.rs evaluates the rules of the namespace before the first
start and before each retry of an activity. `LastFailure contains` is a syntax error in Go
too, because its parser does not know the operator.

Other differences from Go:
- An empty map of round robin weights means the defaults. In Go it gives every priority the
  weight one.
- The readers have no rate limits (`*MaxPollRPS`, `*MaxPollHostRPS`), the thresholds of the
  monitor are off, predicates have no maximum size and the poll interval is fixed.
- The limits of History for persistence do not follow the number of shards of the host, only
  the number of hosts. Those of the task scheduler do.
- A bad command fails the request with InvalidArgument. Go fails the workflow task with a
  cause such as BAD_SCHEDULE_ACTIVITY_ATTRIBUTES.
- Build IDs that Matching assigns to a run or an activity (deprecated versioning) are not
  written back to the mutable state.
- Speculative workflow tasks of updates and GetWorkflowExecutionHistory: Go appends the
  events of an unsaved workflow task to the history it returns. Rust does not.
- Memory timers sleep in a task of the shard, then run once in their own scheduler.
  They are not written to the DLQ or retried, as in Go.
- A failed activity retry dispatch is retried. Go ignores that error.
- Standby clusters check only whether the state still lacks the result, wait for
  history.standbyTaskMissingEventsDiscardDelay, then discard. Go also asks the
  source cluster or the parent, and hands activities and workflow tasks to
  Matching at the end.
- Deletion begins again from the first stage after an error. Every stage can run
  twice.
- Commands for external signals and cancels do not check the limits on pending
  requests or on the size of the signal.
- Close visibility does not clear memo and search attributes from the mutable
  state (visibilityProcessorEnableCloseWorkflowCleanup, off by default).
- Metric tags of executors are empty, and the failure metrics of external
  signals are missing.
- Deletion uses the start time as create time, which is wrong with time skipping.
- An update gets a speculative workflow task, which UpdateWorkflowExecution sends to
  Matching itself. An update that arrives while a workflow task is running gets a
  normal one after it. Go uses a speculative one there too if the worker asks for the
  next task in the answer (ReturnNewWorkflowTask).
- If the answer to a speculative task fails, Go also clears the sticky queue in the
  database. Rust only drops the run from the cache.
- Updates return no link.
- GetWorkflowExecutionHistory appends the events of a transient or speculative workflow
  task to the last page, as Go does, but not for the CLI and the UI.

DeleteWorkflowExecution is ported with the executors. A running workflow is
terminated and its close task deletes it. A closed one gets a DeleteExecution
task. The metric for forced terminations is missing.

Evals: transfer_dispatch follows one workflow task and one activity task from a transfer
row to Matching's task table in PostgreSQL, before anybody polls. Run it with
`gh workflow run evals.yml -f scenario=transfer_dispatch`. Production uses the routed gRPC
clients of temporal-client (Shared::matching, clients.history), never a local handler.
queue_executors is part of every full run. It covers run and execution
timeouts, start delay, the four activity timeouts, activity retry, external
signals and cancels, deletion and the timeout of a speculative workflow task.
retention only runs by itself (-f scenario=retention), because it needs
config/retention.yaml: the default minimum is an hour. Neither covers standby
clusters, archival or tasks in the DLQ.

The eval `dlq_handoff` (dispatch evals.yml with that scenario and history=rust) proves the DLQ
across languages: the timer of a Nexus operation (StateMachineTimer) fires while Rust owns the
shard, Rust writes it to the DLQ, and Go reads, merges and runs it. It needs a Go frontend, for
AdminService. Give it another unported kind once Rust runs StateMachineTimer.

Rust refuses to load a run with state machines (a Nexus operation). So every task of such a run
goes to the DLQ, ordinary ones too, for example workflow tasks and timeouts, until HSM is ported.
Also those that Go had finished before the swap, because Go saves its queue state only now and
then. Merging them with Go is safe: it drops the finished ones. Do not swap a cluster with
running Nexus operations to Rust before that, unless you merge the DLQ afterwards.
Green in run 51559795067 on 883f6729: Go read and merged all nine tasks of the run (transfer 2,
timer 4, visibility 2, outbound 1), and the operation then timed out exactly once.

Two traps for scenarios: the server sends an SDK worker a made-up close event of type
continued-as-new for some history filters, so read all events to see the real one. Go also appends
the unsaved events of a transient or speculative workflow task to the history it returns, so
compare with the history length in the database, not with the number of returned events.

## Checkpoints

The queue-checkpoints workflow runs three Rust processes with an in-memory shard store.
Only the serialized shard and transfer rows cross process boundaries. Go decodes them,
checks IsTaskAcked, converts the queue state and reserializes the tasks between owners.
The first owner leaves the second delivery pending. Its replacement must run only that
task. The last owner must execute neither. This exercises codecs and process restart,
without a database driver, a live lease race or a real Matching dispatch.

A test clock held fixed must also set shard_first_update_interval to zero. In run
51509113839 the first two owners completed tasks and forced updates by task count.
The final owner had no work, so the initial time gate prevented its checkpoint.

### Go's order of a checkpoint

queues/queue.rs follows Go's queueBase: shrink the slices, drop empty readers, delete the
finished rows, then store the state. If the deletion fails, the state is not stored, so the
next owner delivers those tasks again. The first checkpoint of a new range ID deletes again.
Checkpoints run on their own timer (interval and jitter from dynamic config, retry after
100 ms to 5 s), not after every batch. New ranges join the last slice, except after five
minutes. shrink can narrow a scope to the namespaces that still have pending tasks.
QueueOptions therefore has new fields, and compact is now a dynamic property.

Before queues/queue.rs, Rust never deleted finished tasks. The full CI stayed green, because no
scenario looked at the task tables. The eval dlq_handoff now waits until the row of a finished
timer is gone.

### Generated sequences

The sequences job has Go generate 200 random sequences of new tasks, ranges, reads, task
results, checkpoints and changes of owner. evals/internal/historyqueues/testdata holds the
generator, which an overlay builds into Go's queues package. It calls queueBase itself, with
real readers, slices and executables. Rust repeats the steps (shard/tests/queues/sequences.rs)
and must give the same scopes, deliveries, rows and results. Each new Rust owner starts from
the state that Go stored. Go then repeats them from the states that Rust stored.

Reads cover holes in the IDs, short and empty pages, and pages that fail. Checkpoints can fail
to delete or to store. Go's job fails if the sequences miss one of these cases. Both sides use
an in-memory store with the same paging rule. The timers, the scheduler, a database and
concurrent steps are not part of this comparison.

Go's reader forgets its position if shrink removes the slice that it reads. Only a new range
or a merge sets it again, so the generator always follows a checkpoint with a range.

Go's first reader keeps a slice without tasks until the next checkpoint, and reading that slice
uses up one read. Rust does the same, or the two would read different tasks after a restart.

## Landing of Rust History

`worker/m6-matrix` carries it. The evals run Frontend, History and Matching in all eight combinations:
baseline, three single swaps, three pairs and `rust_together`. The matrix stops at the first combination
that fails, so later ones have no result.

To look for a failure that depends on timing, start `evals.yml` by hand with a single scenario, more
`iterations` and `log_level=debug`. `restart_frontend` repeats when it is chosen alone. Runs by hand on the
same branch cancel each other, so a second one needs its own branch.

Open, neither cause is proven:

- `restart_frontend` failed once with all three services in Rust (CI 51540685604, b0c81916): an activity
  was scheduled after the restart and never completed. Two fixes since then could explain it: Matching
  kept polls of the stopped Frontend, which swallow a task ("Requests end with their client" in
  [matching.md](matching.md)), and History did not send a task to the normal queue when Matching answered
  that the sticky worker is gone (`services/history/dispatch.rs`).
- `queue_executors` failed once with Rust History (CI 51560252264, 20887cda): a deleted closed run was
  still there after 45 s. The deletion waits for the checkpoint that covers the close task, at most 34.5 s
  after the close, and tries again after 3 s times 1.5 per attempt, less up to 20 %. Go has the same
  delays, which rarely add up to 45 s, so the limit stays. At debug level, "Deletion waits for the
  checkpoint of the close task" shows the queue state that it saw.

### Deletion timing in the production matrix

Correction from the artifacts of 51560252264: rust_history passed. rust_together failed
while Describe still returned the closed run, before the visibility check. The original
logs do not show the exact checkpoint time. Both implementations increment the attempt
before computing dependency backoff. At 90% of nominal delays, attempts after the first
failure occur around 4.05, 10.13, 19.24, 32.91 and 53.41 seconds. A checkpoint at 34 s
therefore misses the fourth retry and the fifth is outside the 45 s assertion.

Actions uses config/matrix.yaml for both the Go baseline and every swap. A 10 s transfer
checkpoint interval (up to 11.5 s with jitter) leaves time for multiple retries. The
production defaults, dependency check, retry policy and deletion deadline are unchanged.
Standalone evals without DYNAMIC_CONFIG still exercise the server defaults.

The services map in rust_together.json at 20887cda has Rust History and Go Frontend,
Matching and Worker. In that run the label repeated the single swap. Job 159356824187
logged the tenth iteration's activity dispatch at 10:21:44.828 UTC and the timeout at
10:22:29.903 UTC, putting the start of the 45 s wait around 10:21:44.9 UTC. History
first received its restart signal at 10:22:35.766 UTC. The info logs cannot establish
when the checkpoint ran or which retries occurred. The schedule above explains a
possible timeout, not an observed sequence for that run.

Dispatch Evals with scenario=queue_executors for a focused comparison using the
original 30 s interval. The full matrix checkpoints the transfer queue about three
times as often, which also increases checkpoint writes and can advance cleanup.

### Closed deletion controls for the M3 deadline change

The focused `queue_executors` dispatch used one iteration, manual Rust History
with Go peers and PostgreSQL. Both revisions pin Go at
`6f1263af4e13f70502187053004d4680d582e043`. Keep the empty dynamic config,
45 s Describe deadline and subsequent visibility check for this comparison.

At `f6a020da6fcbf598a71c018ab5ce25dd083467a2`, run 52048073762 job
160932315025 passed all-Go and each single swap, then failed closed deletion
with Rust Frontend and History. Unchanged repeat 52049781384 job 160937846431
passed all eight combinations and the extra History-only comparison.
Debug repeat 52049837489 job 160938023638 also passed all nine. The combined
Frontend and History log showed four checkpoint waits for task 1048592, the
last at +18.816 s. Parent info run 52049784335 job 160937855829 passed all nine.

At parent `35d35126a7f0b57ff607d4da70852260ea3dd1f4`, debug run 52049840952
job 160938034699 passed all-Go and Rust Frontend, then reproduced the same
Describe timeout with Rust History and Go peers. In the rust_history artifact,
02-history-rust.log shows close task 1048617 for run
`c3aa8280-2870-4cb4-bbbd-e7e449759fb6` waiting with queue state None at
03:43:59.223 UTC and again after 3.989, 10.513, 20.114 and 33.187 s.
The assertion failed at 03:44:44.223 UTC. The next dependency retry needed at
least 18.225 s (3 × 1.5⁵ × 0.8), more than the 11.813 s left. A checkpoint
immediately after that last attempt would still have missed the assertion.

See History engine/delete.rs for the transfer close dependency and
queues/queued_task.rs for rescheduling. Go service/history/queues/executable.go
and common/util.go use the same dependency policy. This establishes a missed
retry window on the parent without Rust Frontend or virtual time. The original
info log lacks the retry trace, so its precise cause remains unconfirmed.

### Deterministic close checkpoint replay and failed checkpoint retries

Pinned Go 6f1263af4 and Rust both start a transfer checkpoint timer at 30 s
with 15% jitter. For a nonzero close task ID, missing transfer queue state
means pending. The exclusive reader watermark must pass the task and no
reader scope may contain it. See Go transfer_queue_task_executor_base.go,
queues/util.go and Rust engine/delete.rs, queues/convert.rs. The task attempt
starts at one and increments before the dependency delay is selected.

Dispatch queue-checkpoints.yml. TestCloseCheckpointWindow runs inside the
pinned Go queues package by overlay. It checks the actual policies' bounds
and writes a replay with fixed 90% draws for attempts 2 through 6. Rust
recomputes the times from its dependency policy and compares acknowledgement
at every step. With the checkpoint at +30 s the first eligible retry is
+32.90625 s. At +34 s it is +53.409375 s. Both checkpoints fit the default
jitter range. These are synthetic watermark transitions with no outstanding
reader scopes. They demonstrate the timing window without waiting on a clock
or claiming that Go timed out in a live run.

Checkpoint **failure** has its own retry timer. Go queue_base.go uses
createCheckpointRetryPolicy and resets the retrier on success. Rust previously
doubled a fixed 100 ms delay to 5 s. At e68d754ba0acc9523c7072f7f1ceaaa5990df78b
it uses the same exponential policy with 20% downward jitter, no expiration
and a fresh attempt count after success. This leaves range completion before
state publication, the close dependency, ordinary checkpoint schedule and
45 s assertions intact. No failed checkpoint write was observed in the parent
timeout. This fix does not prevent the ordinary missed retry window.

Debug Evals 52053045471 at e68d754b passed all eight queue_executors service
combinations and the extra Rust History run with Go peers. The combined
Frontend and History run waited four times for transfer task 1048624.
Queue checkpoints 52055123575 at 94c1bdc04bca168cc39e417ef772574126bd704b
passed the Go replay, both Rust controls, History formatting, 200 shared
sequences and the restart job with Go rewriting Rust checkpoints. Only
tests and workflow wiring changed between the two tested commits.

### Active transfer follow-up

ReleaseLimiter runs before acquiring workflow state. A workflow can be deleted
by the time its slots must be released. The active executor uses HistoryClient
to route ConcurrencyService.Batch by namespace ID and limiter key. Each
concurrency limiter gets one call with a single release slot, even when two
keys match. Attempts share a three-second deadline. Wait for all calls, then
report errors in input order. An unknown limiter type is terminal. With multiple
ordinary RPC failures Rust retains the first service error code and joins the
messages. Go errors.Join can expose every underlying error type.

Rust hosts with M1 concurrency support serve Batch and Wait. The release
transfer still handles older owners without that service. An Unimplemented
response preserves the task for redrive even if ordinary terminal errors
would otherwise be dropped. See [limiter dispatch](history-limiter-dispatch.md).

ResetWorkflow reads the current pointer for closed runs, ignores superseded
runs and pending children, checks the global namespace start version, and
rechecks bad binaries against the current namespace. A removed bad binary or
expired reset point needs no reset. Eligible points now use the same history
replay and persistence code as ResetWorkflowExecution.

History compatibility overlays tests into the pinned Go history package.
The release comparison checks ten lists including empty, repeated keys, multiple
failed calls, unsupported types and mixed errors. It compares serialized Batch
requests without relying on call order, terminal classification and messages.
The Rust integration test is ignored in normal cargo test because it requires
the Go-generated trace. The reset tests cover an obsolete reset on an execution
without a bad binary. Rust also checks the closed current run.

### Restart timing control

With Matching's dropped-request guard enabled, 51569441020 passed 160/160
restart_frontend iterations with a maximum of 5.14 s. Control 51572951115 at
6674631b disabled the guard and passed 160/160, but rust_together had p50
15.1 s, max 27.0 s and ten iterations above 15 s. rust_frontend_matching
had two slow iterations and a 15.1 s maximum. The other six combinations
stayed within 5.13 s. The guard addresses the observed delay. Neither run
reproduced the original failure in 51540685604. Keep wip/m2-restart-control
out of production branches.

### Automatic bad-binary reset

The active transfer takes a low-priority run lease and rechecks the first
resettable, unexpired point whose checksum is currently marked bad. The same
selector is used when producing the transfer. The reset reason is the namespace
entry's reason. The fork keeps the event immediately before the point's first
completed workflow task. Its version comes from the base history. An inherited
point can belong to a previous run. Acquiring that second lease is bounded
because manual reset acquires the base before the current run.

Use the internal reset operation with the leases already held. Calling the
public RPC would acquire the run again and apply user-initiated rate limits.
Automatic resets exclude no reapplicable events. The request ID is fresh with
deduplication enabled and otherwise comes from the base start. Unsupported
replay paths and malformed point boundaries detected before replay surface
as unported tasks for redrive. No second reset should occur when a transfer
for the replaced run is delivered again.

The auto_reset Evals scenario stamps a workflow task, completes a second task,
then uses Go Frontend for UpdateNamespace and restores the selected Frontend.
The SDK connection may still be reconnecting when the new frontend is healthy,
so the namespace update waits for channel readiness. Restarting the selected
History loads the new namespace configuration. A signal triggers the transfer
without any reset RPC. Check the reset failure, fork, termination, both signals
and Go takeover. The reset_handoff scenario separately covers manual reset.
The shard tests also exercise duplicate transfer delivery and a reset across
continue-as-new. The integration base includes Matching 96d0d3cd and the M6
reset and M1 callback handoff at 372af26a.

The reset follow-up combines f8a2ac78 with callback integration c1b0bf9e,
including the persistence harness. It keeps M1's full-precision limiter timer
guard. Auto-reset supplies no post-reset operations. Both reset paths reapply
Nexus outcomes through the same HSM code. A failed replay must propagate to
the queue executor so that unsupported work remains available for redrive.

### Cron child transfer

Go's active transfer copies the initiated cron schedule into the child start
and calls CreateHistoryStartWorkflowRequest. Use temporal_validation's
history_request with the transfer clock for the same first-task backoff,
initiator and execution expiration. Keep the stable creation request ID,
parent clock and root identity. The command validator already checks cron
syntax. Cross-namespace and versioned children remain gated.

The child_workflow comparison starts an hourly child, waits for its run ID
and closes the parent with termination policy. The parent initiation and
child start must agree on schedule and linkage. A cron initiator and roughly
one hour of backoff must precede termination at event 2, with no task in
between. This covers delayed startup and closure before the first tick.

Actions at 7cff78ff passed focused child_workflow 8/8 (51870859918) and
full CI 352/352 (51870773350), including 16 child_workflow results across
both Worker implementations. The dedicated official SDK grid was skipped.
The underlying SQL fences at f47e6e1a passed supplemental CI 51869442364
with 352/352 results. These runs do not test a second cron occurrence.

### Cron occurrence handoff

The integration of 04cbaf5f and db01a88e adds the focused child_cron_handoff
selector. Run evals.yml with iterations=1. The pinned Go baseline in
51879912568 showed termination at event 5, after task completion at event 4.
The original fixture incorrectly expected a sixth event. On f5089590 run
51881544330 passed all eight service combinations. Each comparison ran two
chains, moving History to Go and then back to the selected implementation
on a fresh chain. Go History rows restart Go in both directions.

The first child completes its workflow and publishes the next run before the
swap. The second run can already be scheduled at takeover. The replacement
owner polls, starts and completes its first workflow task with no commands,
then receives an explicit termination. This exercises task execution beyond
startup, without completing the second workflow or creating a third run.
Both five-event histories must retain positive backoff up to two seconds,
cron initiator, first-run and predecessor links, and parent initiation ID.
The parent records one child start and one termination referencing the second
run, with no intermediate child completion. Describe by workflow ID must
return that terminated successor. These checks inspect current state and the
two linked histories, not an exhaustive SQL scan of unrelated branches.

Full CI 51883591183 on corrected f5089590 passed 352/352 including 16
child_workflow rows. The handoff selector runs separately in 51881544330
on the same SHA. CI 51879870430 also passed on the earlier 96e141cf.

### Scheduler, single-marker replication and child integration

b8f24148 merges 7e8625ba (bf97edaa plus f3c65f79 with M6 notes) and
13105abc. Retain the scheduler selectors and child_cron_handoff together.
All nine Actions workflows passed on that exact SHA. CI 51891593100 had
352 passes, child_cron_handoff 51891595814 had eight, and global restore
51891615516 passed 28 cases. Separate global_restore selectors passed for
delayed_completion 51891598620, stream_commit 51891601401, former_prefix
51891604415, divergent_reset 51891607405, reset_atomic 51891610271 and
reset_atomic with reset_mysql 51891612739. M6 owns the downstream merge
with the additional notes at ad5fbcb9. Multi-marker work is separate.

### Cross-namespace child commands

Pinned Go resolves the target before validating the child command. The
system.enableCrossNamespaceCommands default is false. With that switch on,
local namespaces are permitted and the existing external-command policy
also handles matching single-cluster namespaces. Record the resolved ID
on the initiation so subsequent transfers and parent notifications retain
the right namespace. Versioned child starts remain gated.

On 7f85cb8e the enabled child_cross control 51893678007 passed Go and
failed Rust History with the unported child error. On 57ce79f7 the same
scenario 51894057144 passed eight combinations, as did same-namespace
51894063031 and CI 51893867866 (352 results). Only child_cross uses the
opt-in config. Two fresh local namespaces exercise the two cron occurrences
and both handoff directions, checking target name and ID on initiation,
start and termination, and parent namespace on both child runs.

Disabled control runs 51893681071 and 51894060084 misclassified Go SDK
service errors using raw gRPC status. Fixture-only 562758d3 uses errors.As.
child_cross_disabled 51895885702 passed eight combinations with the same
Rust code. It requires InvalidArgument, the bad-child workflow task failure,
a replacement task and no child in the target namespace. The live cases
do not exercise global namespace routing or versioned worker dispatch.

### Legacy versioned child dispatch

The isolated integration 93dfd10b combines 4fdb7324 and 107e47fe. Actions
passed eight service combinations each for child_cross 51902852155,
child_cross_disabled 51902855355 and child_cron_handoff 51902861213.

For the separate child_versioned comparison use evals.yml with iterations=1.
Only that scenario and build_handoff opt into the legacy compatibility APIs
and single-partition config. The cross-namespace switch stays off. An
unversioned parent creates a same-namespace child on its own queue. Build
a1 completes its first task. Add compatible a2, make unrelated b1 the new
default, replace History, then signal the same child. Require NewerBuildExists
naming a2 on a stale a1 poll, both completion stamps, the original child run,
one signal and a single linked completion on the parent. Reverse the handoff
with a new chain. This is compatible-set routing, not deployment overrides,
assignment-rule redirects, or inheritance from a versioned parent.

The unmodified History control 6180fac0 in 51903191470 passed pinned Go
but returned no first a1 task with Rust History. In both Matching servers,
legacy version sets clear the poll's build ID before RecordWorkflowTaskStarted.
Permit this hidden-ID case and preserve the guard on deployment and visible
versioned IDs. Use the shared workflow-task directive for initial assignment
and subsequent routing by the recorded worker stamp. Do not store a v2
assigned build ID for a legacy set. The fixed 72747ad6 passed all eight in
51903523101. This scenario does not run as part of default CI.

Full CI passed 352/352 on 93dfd10b (51902842896) and 72747ad6
(51903457575). On 72747ad6 build_handoff passed both cases (51903529275),
and child_cross (51903532021), child_cross_disabled (51903534767) and
child_cron_handoff (51903537671) each passed eight combinations.
