# Can History verify a scheduler callback from durable state?

Assessment at `372832680` (main `68ab2e943` plus integration evidence).
Keep new registrations behind `eval-scheduler-start`. The durable state
contains useful evidence, but the receiving History engine has no operation
to obtain an authoritative dispatch decision from the scheduler owner.

## Where the evidence lives

Paths below are relative to `rust/crates/temporal-history/src`.

* `workflow/mutable_state/callbacks.rs::scheduler_token` checks the namespace,
  scheduler root, nonempty run and request ID. These identify a lookup key.
  The caller can supply all of them, including the public identity and target.
  The root reference does not identify the Invoker task transition or offset.
* `engine/start.rs::start_workflow_execution` runs on the target workflow
  shard. `engine/delete.rs::any_run` uses that engine's cache and the supplied
  shard. Changing its key to a scheduler ID does not route to the scheduler
  owner. The two IDs can map to different shards even in one namespace.
  `handler/scheduler.rs::scheduler_reservation` routes by schedule ID, but
  DescribeSchedule accepts no exact run or pending dispatch to validate.
  A read of the current schedule could select a replacement after deletion.
* On the owner, `workflow/mutable_state/scheduler.rs::scheduler_invoker_state`
  decodes only the Invoker data blob. A matching buffered request can be
  waiting, backing off or already started. The sender's `scheduler_dispatch`
  also checks the task category, path, destination and logical task.
  `temporal-chasm/src/live/tasks.rs::check_side_effect_task` compares the
  component's initial transition and matches the task transition and offset
  in the node's side-effect tasks. The owner can then reconstruct the
  eligible start using `temporal-chasm/src/scheduler/outbound.rs::request`
  for the supported tracked shapes.

## Required contract

Route a server-internal lookup to the active scheduler owner before taking
the target pointer lease. Verify the exact current scheduler run and recover
the dispatch from persisted Invoker task metadata. Require one eligible
start and compare its complete effective request after the same Frontend
and History normalization, including input, workflow type, queue, conflict
and reuse policies, target, request ID and sole callback. A matching ID
alone could authorize different workflow input. Treat ownership loss as
retryable and unsupported owners as unavailable for this path. A local-only
shortcut would make acceptance depend on shard placement and break mixed
Go/Rust ownership.

Define when authorization becomes durable. A point-in-time read can race
a pause, deletion or takeover before target creation. One option is an
owner-persisted dispatch decision bound to the exact request and generation
that survives retries until the target outcome is reconciled. The sender's
post-RPC ownership check in `engine/scheduler.rs::dispatch_tracked_start`
protects acknowledgment only. It cannot undo a target already created.

Handle duplicate delivery separately. `engine/start.rs` constructs a new
run before the create conflict exposes `current.request_ids`. A blanket
pending-task check there would reject a valid replay after acknowledgment.
For an existing matching start, verify the original target registration and
return its existing run without creating or attaching anything. An options
update request ID cannot establish that start. Preserve the existing
[replay control](schedule-selected-handover.md#receiver-provenance-and-registration-replay).

## Binding a retry to the persisted source record

[Focused scheduler_transfer_retry 53007252996](https://github.com/auenkr/temporal-rs/actions/runs/53007252996)
passed at `1a3c2b077` on PostgreSQL. Under `eval-scheduler-chain`,
`engine/scheduler.rs::persisted_scheduler_start` reads the exact scheduler
run from persistence after releasing the queue lease. It reconstructs
mutable state independently of the cache, requires active ownership,
checks the current run pointer and compares the eligible Invoker transfer
with the queued task, including task data, generation, offset, attempt
and the complete outbound request. Only the reconstructed request goes
to Frontend. This applies to tracked retry fixtures, including the limit
variant. The focused run exercised the retry path through attempt four.

After committing backoff the sender reads storage again with the old
transfer and attempt. The matrix requires a newer version and rejection
on each Rust owner. In `scheduler-source.txt`, scheduler run
`01a2cd33-4f1c-7332-9b01-16ef88bb73ba` and request
`sched-auto-9b3cf4f3-1287-5ccd-a3a4-f70acdef8455` stayed fixed.
Attempt two bound at DB version 8 and was rejected at 9. After restart
attempt three bound at 14 and was rejected at 15. Go committed attempt
four with the original target `01a2cd33-4f29-7038-a8ba-2d237884b070`.
Pinned Go also recovered on attempt four.

### Remaining production dependencies

The persisted Invoker proves eligibility at read time only. The record,
current pointer and ownership checks are separate reads. They cannot
exclude a pause, deletion or ownership change before target creation.
No independent durable grant was written. A Rust-only field would need
Go support for issuing, preserving and retiring grants during takeover.
The receiver still needs a trusted internal route to the active source
owner, a shared request normalization contract across Frontend and
History, and a decision bound to the scheduler generation and target
that survives an ambiguous RPC until reconciliation. Existing target
replays need independent verification of their original registration.
This run tested source ownership changes only. It did not establish
cross-shard receiver authorization. Keep both production gates closed.

## Durable target decision for cross-shard replay

[Focused scheduler_transfer_retry 53015831325](https://github.com/auenkr/temporal-rs/actions/runs/53015831325)
passed at `68a628d73`. The `chain-reverse-retry-replay-` fixture starts
on Go. Under `eval-scheduler-chain`, Rust checks the existing target
before constructing a new run. A missing current pointer returns NotFound.
The running first execution must carry the original create request ID,
a workflow-start request entry and one validated standby registration.
An options update cannot substitute for the start. The replay returns
the existing run without writing a callback or creating a target.

[First comparison 53012031413](https://github.com/auenkr/temporal-rs/actions/runs/53012031413)
rejected a legitimate retry on Rust. Go's `Node.structuredRef` includes
the execution watermark while the Rust sender builds a root reference.
Accept either the stored callback or the root callback derived from that
record with only the execution watermark removed. The caller cannot
choose another watermark or change the scheduler run. Resolve the first
run using History's existing first-run lookup.

PostgreSQL confirmed scheduler and target shards 3 and 2 on pinned Go,
and 2 and 4 for mixed History. The mixed source rejected attempts two
and three after backoff commits at versions 9 and 16 respectively.
After Go committed attempt four, Rust rejected a callback with another
scheduler run and a replay for a missing target. These two negative
controls exercise the Rust fixture only. Valid replay on Rust and then
Go retained target `01a2cd6b-2a8b-7b9b-a0c4-4dac2d745be2`, one callback
registered at 18:44:42.251761648 UTC and zero attempts before closure.

This proves replay of a Go-created decision across distinct shards with
sequential History owners. It does not cover independently running owners,
closed targets or first creation. Before creation there is no target
record to consult. The public start RPC carries no trusted dispatch
decision tied to the normalized payload and scheduler generation. A
durable source decision plus a server-only way to verify and reconcile
it across owners is still required. Production registration stays disabled.

## First creation with a single-use decision on one host

[Focused scheduler_first_grant 53020602675](https://github.com/auenkr/temporal-rs/actions/runs/53020602675)
passed at `9337547ce`. This isolates one automatic start in a private
directory created by the runner for Rust History processes. The harness
supplies the directory only. History derives the decision from the fresh
persisted source check above. Caller identity, workflow prefix and callback
token cannot mint a decision. The prefix selects the restricted fixture.
The Rust implementation is confined to `eval-scheduler-chain`.

1. The Go overlay fails the first dispatch before the RPC. Both baseline
   and candidate verify zero targets, persist backoff and pause the schedule.
2. On attempt two the active Rust source verifies the current scheduler
   run, logical transfer and attempt, then constructs the expected History
   envelope from the reconstructed request. This includes namespace ID,
   target, request ID, input, queue, callback with the exact scheduler run,
   search attributes, policies and timeouts. The fixture models pinned Go
   Frontend defaults for a top-level non-cron start and uses Rust History's
   normal start preparation. It compares the complete prepared protobuf.
3. The source exclusively creates and syncs the record, publishes it by
   hard link and syncs the directory. The target holds the current pointer
   lease. If no target exists it requires an exact match and links the
   issued record to a unique claim before calling create with no predecessor.
   No RPC supplies a path. The claim is never released during the case.
4. Once a target exists, replay checks the original persisted registration
   and claimed namespace, target and request. Replay does not create or
   attach anything. Go takeover uses normal Go start deduplication.

Both comparisons used scheduler shard 4 and target shard 2. The candidate
rejected a request with its input removed before accepting the original.
`scheduler-grant.txt` recorded one creation and two Rust replays for
`ac34a889-1824-440c-b0f3-a8999da3d57b`. The first replay followed a lost
reply and Rust restart. Go recovered the same run on attempt four after
the next lost reply. A later Rust owner rejected a different scheduler run
and a missing target, then replayed the accepted registration. Go replayed
it again. The source rejected stale transfers at DB versions 9 and 16.

### What still blocks production

The file survives process swaps on this runner only. The fixture removes
it after the replay checks. It assumes a trusted host, a single decision,
and no deletion or failover during publication. Source eligibility and
publication are separate operations. At this revision a crash after claim
and before target commit left creation blocked. The following fixture
covers one controlled recovery.
Production needs a shared server-only decision store with source ownership
and generation fencing, a claim tied transactionally to target creation or
recoverable by reconciliation, Go support for the same protocol, and
retention rules covering retries and ID reuse. General request normalization
also remains open. Production registration and dispatch stay disabled.

## Recovery after claim and before target commit

[Focused scheduler_claim_recovery 53029323873](https://github.com/auenkr/temporal-rs/actions/runs/53029323873)
passed at `642b4ccfa`. The Go baseline exercised retries and handover.
The mixed case killed Rust History after it synced the claim and before
it built a target. PostgreSQL still contained zero targets. The durable
record now reserves a target run UUID and binds the prepared request,
source DB version, physical transfer ID and serialized CHASM task metadata.

On restart the receiver rejected the original request without a fresh
source decision. A probe with the wrong transfer ID could not reactivate
the claim. The source reloaded the active scheduler and eligible attempt,
checked the complete request and exact transfer against both files, and
enabled one use in this process. The target checked the current pointer
under lease, synced an exclusive resume link, checked shard ownership
again and used the reserved run ID. Existing targets use replay checks.

The scheduler on shard 1 recovered transfer 3145737. Shard 4 created
`51a65390-2594-49af-8a28-dead11d27735` exactly once, matching the UUID
logged at the crash. Both Rust replays and Go takeover kept that run.
The altered input, stale scheduler generation and unrelated target failed.
Source attempts two and three lost eligibility at versions 10 and 16.

[First run 53025907173](https://github.com/auenkr/temporal-rs/actions/runs/53025907173)
rejected recovery despite an unchanged transfer ID, transition and offset.
It did not record the version pair, so the exact mismatch remains unknown.
Recovery now permits a newer row only with the same live transfer and
decision. The passing run observed version 9 on both sides of restart.
The next fixture exercises the advancing-version case.

This is one controlled recovery on a single host. Source and target
shards share a process-local authorization and private files. Recovery
assumes the prior process exited and the harness confirmed no target
commit. A second crash after the resume link fails closed. Independent
hosts still need a shared fenced decision, atomic commit or durable
reconciliation and Go participation. Production registration stays off.

## Recovery after a Go owner advances the source

[Focused scheduler_claim_advance 53034252519](https://github.com/auenkr/temporal-rs/actions/runs/53034252519)
passed at `f3207945f`. The Go baseline ran the normal retry and replay
sequence. In the mixed case Rust issued the claim at source version 8.
After the crash PostgreSQL showed zero targets. An interim Go owner
blocked dispatch of the pending start and changed the pause note through
PatchSchedule. The source was already at 9 immediately before the patch
and reached 10 afterward. The test checked the persisted note, unchanged
live transfer protobuf for task 3145735 and zero targets before recovery.

On restart Rust rejected the inactive claim, a different transfer ID and
a snapshot below the issuance version with the correct task ID. It then
accepted the same eligible transfer and prepared request at version 10.
`scheduler-claim-versions.txt` records 8 and 10. The matrix requires a
strict increase. Backoff retired the two Rust transfers at 11 and 18.

Scheduler shard 3 and target shard 4 retained one reserved target run
`25e4cbcd-e3ba-4808-93f9-fbba601844f0` through two Rust replays and Go
takeover. Altered input, a stale scheduler generation and a missing target
were rejected. This covers a paused schedule whose transfer stays live
across the write. The interim Go process never claimed or created the
target. The single-host limits above and disabled production guards remain.

## Rust adoption of a target created by Go

[scheduler_claim_go_target 53198614213](https://github.com/auenkr/temporal-rs/actions/runs/53198614213)
passed both jobs, Go baseline and Rust candidate, at
`7e38d2237c06c17e8cfdfef45ba873dbc85ec44c`. One iteration each,
over the internode mTLS profile below.

Pinned Go commits the target and its callback through StartWorkflowExecution
and the response is lost. Go writes no fixture SQL grant: the table had zero
rows before Rust adopted. Rust reads the persisted start and registration,
compares them with the request rebuilt from the scheduler, and only then
records the decision with the existing run ID. It never creates a target.

| | Retry success | Retry exhaustion |
|---|---|---|
| Later retry authors | Go → Rust | Rust → Go |
| Target run, unchanged throughout | `01a2d334-1310-7783-85be-1f659cc8ea7a` | `01a2d33a-87e3-7b09-884f-7d9908aa5593` |
| Source → target shard | 1 → 2 | 2 → 3 |
| Issuer → recovery process | 43276 → 43989 | 48955 → 49615 |

* Both jobs recorded 1 adopted, 0 created, 3 replays and 1 altered-input
  rejection. Each of 4 adoption checks refused 8 cases: a missing target and
  a changed request ID, type, queue, input, retry policy, timeout or callback.
  Two RPC probes also refused a missing and a replaced target.
* Rust crashed after adopting. A Go owner advanced the source, and Rust
  recovered with replacement certificates (versions 8 → 11, ranges 3 → 5).
  Go committed the final scheduler attempt. There was one callback
  registration, and one terminal outcome after Rust and Go restarts.
* The prior observer certificate, a wrong role and a stale digest were denied.

Two differences from Rust-created targets broke earlier runs:

* Go's stored callback reference carries an execution watermark
  (`execution_last_update`) that Rust's root reference lacks. Recording a lost
  response with the adopted request failed with `tracked scheduler request
  changed`. Record the outcome against the original source request.
* Both receivers drop that watermark on completion, so an exact comparison
  with the stored reference failed with `missing or stale scheduler history
  evidence`. Recover the stored reference from the durable decision and accept
  only the same reference reduced to `ComponentCreation`. Every other
  difference must still be refused.

| Run | SHA | Result |
|---|---|---|
| [Evals 53189234289](https://github.com/auenkr/temporal-rs/actions/runs/53189234289) | `5e64cf70d` | Both failed: retry lost after recovery |
| [Evals 53193748882](https://github.com/auenkr/temporal-rs/actions/runs/53193748882) | `4c7c83ee2` | Both failed: final callback |
| [Checks 53193775883](https://github.com/auenkr/temporal-rs/actions/runs/53193775883) | `4c7c83ee2` | Default Clippy, default server check, go vet and 530 History tests passed (10 ignored); fixture Clippy failed |
| [Evals 53198614213](https://github.com/auenkr/temporal-rs/actions/runs/53198614213) | `7e38d2237` | Both passed |
| [Checks 53201675103](https://github.com/auenkr/temporal-rs/actions/runs/53201675103) | `de4775562` | Format, fixture Clippy and fixture tests passed |

`de4775562` changes one test-only line after the passing Evals. The default
build checks were not repeated after `4c7c83ee2`; every later code edit is
compiled only with the `eval-scheduler-chain` feature.

### Targets closed before their run ID was recorded

[scheduler_closed_target 53215538942](https://github.com/auenkr/temporal-rs/actions/runs/53215538942)
passed for the Go baseline and the Rust History candidate at
`933ba99c0bf5d97578f220c409bb1d62505a5fc7`, one iteration each. Go creates
five targets, loses every start response, and accepts each target's result
before the retry is due. The start then has a result but no run ID. Owners
run in sequence: the owner under test, a second process of it, then Go.

| Case | Go owner | Rust owner | Go after Rust |
|---|---|---|---|
| Success | original run recorded | original run recorded | unchanged |
| Run timeout | original run recorded | original run recorded | unchanged |
| Exhausted retries | start dropped, 0 actions | first run recorded, 1 action | unchanged |
| Target deleted | second run created | refused, start stays pending | second run created |
| Workflow ID reused | start dropped, 0 actions | refused, start stays pending | start dropped, 0 actions |

Why Go differs: it always sends the start again and relies on request ID
deduplication against the current run. A retry successor has a request ID of
its own, so Go gets AlreadyStarted for its own target and drops the start.
After a deletion nothing is left to deduplicate against.

Rust reads history instead, for schedules with the prefix
`chain-reverse-retry-closed-` in an `eval-scheduler-chain` build. It needs no
grant table and never sends a start on this path.

* **Exact run.** It goes from the current run to the first run of its chain.
  That run must hold the scheduler's request ID and match the persisted start
  and callback. A closed chain must end at the current run.
* **Exact generation.** The source transfer must still be bound, the stored
  callback reference must pass the staleness check against the scheduler's
  transition history, and an early result must have the status and close time
  that history proves. The write is still conditional on the shard range.
* **Refusal.** A missing, unmatched or unproven target returns `Unavailable`
  and writes nothing. The attempt number cannot prove that no start was sent,
  so a missing target is never treated as safe to create.

Rust proved 3 targets once each, and each proof also refused 8 altered
expectations. It refused the deleted target as `missing` (27 times) and the
reused ID as `unmatched` (28 times) across two processes. Those repeats are
the queue retrying, not new decisions.

A duplicate callback with a different result was replayed with the original
token at the handovers and after each owner settled. It never changed the
result, run or action count. In the deletion case the second run failed for
real; its callback carries the same request ID and was ignored too.

Two traps for eval authors:

* A retry successor registers the inherited callback under its own request
  ID, while the token names the scheduler's. Compare the token with the
  scheduler's request ID.
* In awk, reading `proven[id]` creates the entry. Use `id in proven`.

| Run | SHA | Result |
|---|---|---|
| [Evals 53206623205](https://github.com/auenkr/temporal-rs/actions/runs/53206623205) | `d79f6d6ae` | Failed: Rust build |
| [Evals 53208191777](https://github.com/auenkr/temporal-rs/actions/runs/53208191777) | `d53b3a763` | Failed in the Go baseline: eval token check |
| [Evals 53210144942](https://github.com/auenkr/temporal-rs/actions/runs/53210144942) | `8bc68703b` | Both scenarios passed; the evidence count failed |
| [Evals 53215538942](https://github.com/auenkr/temporal-rs/actions/runs/53215538942) | `933ba99c0` | Passed |
| [Evals 53215566673](https://github.com/auenkr/temporal-rs/actions/runs/53215566673) | `933ba99c0` | `scheduler_claim_go_target` regression: both jobs passed |
| [Checks 53215539747](https://github.com/auenkr/temporal-rs/actions/runs/53215539747) | `933ba99c0` | Format, go vet, default and fixture Clippy, default and fixture server checks, 42 fixture tests and 530 History tests passed (10 ignored) |

### Limits of closed target reconciliation

* **Go is unchanged.** It issues no grant and does not know about a Rust
  refusal. When Go takes over a start that Rust refused, it creates a second
  run after a deletion and drops the start after ID reuse. A single execution
  holds only while Rust owns the start.
* **Visible difference.** After exhausted retries Rust counts an action that
  Go loses. This is deliberate, but it is not parity with pinned Go.
* **No automatic way out of a refusal.** The start stays pending and the queue
  keeps retrying. The opt-in record below lets an operator supply evidence.
* **Retention.** The proof needs the target's history. Once retention removes
  it, a completed target looks the same as a missing one, and only an export
  made earlier can resolve it.
* **Bounded proof.** A chain over 16 runs, about 1,024 events, 65 pages or
  8 MiB of history is refused even when it is complete.
* **Refused or untested.** By design, reset chains, terminated targets and
  retry successors that are still running are refused, but the comparison
  does not exercise them. It also does not exercise a target that is still
  open when Rust reconciles, a canceled target, or a Continue-As-New chain.

### Planned return to Go after an ambiguous start

`EVALS_SCHEDULER_RECONCILE=1` turns on a durable record and a readiness check
in an `eval-scheduler-chain` Rust History build. It applies to schedules with
the prefix `chain-reverse-retry-closed-`. Only `scheduler_handoff_ready` sets
it; without it, the comparison above behaves as before.

**Record.** `eval_scheduler_reconciliation` has one row per namespace,
schedule, schedule run and request ID. It stores the source shard, range and
record version, the generation, a digest of the bound request, the target ID,
the reason, and the state `unresolved` or `resolved`. Each write locks the
source first. A changed generation reopens the row and clears its evidence. A
resolved row never moves to another run.

**Resolution.** Someone names a run in the row; Rust decides. If that run is
still readable, its live history must prove the start, even when another run
now holds the workflow ID. If it is gone, an exported `History` of one closed
run must match the start and callback, and the scheduler must already hold a
result with the same status and close time. The proof is repeated on every
delivery, so a crash between resolving and recording is safe. Nothing on this
path sends a start.

**Readiness.** `DescribeSchedule` with the metadata header
`eval-scheduler-handoff` returns the run, range and record version, or
`FAILED_PRECONDITION` with the number of unrecorded, unresolved and
mismatched starts. A reply covers the starts of one schedule plus every
unresolved record, so ask for every schedule. Then stop History and read the
three values again. Start Go only if none of them changed.

Results with Go creating the starts and losing every response:

| Case | Unchecked Go | Rust refuses | Wrong evidence | Resolved from | Go after Rust |
|---|---|---|---|---|---|
| Success | original run recorded | no | not needed | live history | unchanged |
| Retention expired | second run created | `missing` | `disagrees` | export | unchanged |
| Target deleted | second run created | `missing` | `unmatched` | export | unchanged |
| Workflow ID reused | start dropped | `unmatched` | `running` | named run's history | unchanged |
| Exhausted retries | start dropped | no | not needed | live history | unchanged |

Four Rust processes ran in sequence: refuse, reject wrong evidence, resolve
but lose the acknowledgment, and record. The harness refused the handoff
while anything was unresolved. Go then kept all five original runs at one
action each and ignored duplicate callbacks.

**What stock Go cannot enforce**

* It ignores the header and returns a normal response. A missing reply header
  has to be treated as "not ready".
* It neither reads nor writes the record. Nothing in Go stops a takeover
  after a crash, or by an operator who skips the check. Go then sends the
  start again, creating a second run or dropping the start as shown above.

**Limits**

* Exports are not signed. They are bound only by request, callback, run ID,
  status and exact close time, so whoever can write the row is trusted.
* Exports of open, terminated, chained or oversized runs are refused. There
  is no way to abandon a start without evidence, so such a handoff stays
  blocked.
* Evidence is submitted with SQL into a table in a disposable database. There
  is no public API, access control or cleanup.
* Owners ran one at a time on one host. The check is for planned handoffs; it
  is not a fence against concurrent owners.
* After exhausted retries Rust still records an action that Go loses.

**Overdue starts at a handover.** Go sends an overdue start while its History
is still starting. Frontend's connection to the previous History is broken
then, and its first redial comes after about a second. Go tries the call only
twice, about 200 ms apart, so the start can fail with `Unavailable`.

Go stores a backoff for that failure, but arms no timer if the start already
has a result: `nextBackoffDeadline` in `invoker.go` skips completed starts.
Nothing then repeats the start at its backoff time. It stays pending until
something else processes the schedule's buffer. Run 53238775438 showed the
failed call, and run 53243814885 showed no attempt in the 60 seconds after the
new backoff time. This is stock Go code; Rust returns the task to its queue
instead of recording an attempt when it refuses a start.

`scheduler_closed_target` therefore stops History, restarts Frontend, and only
then starts Go History. Waiting longer does not help. Earlier passes of this
scenario depended on Frontend reconnecting in time.

| Run | SHA | Result |
|---|---|---|
| [Evals 53223856020](https://github.com/auenkr/temporal-rs/actions/runs/53223856020) | `232459e56` | Failed: the Go control settled jittered retries in the wrong order |
| [Evals 53227841656](https://github.com/auenkr/temporal-rs/actions/runs/53227841656) | `7b7bdfdf4` | Failed: the eval expected a recorded schedule to stay blocked |
| [Evals 53232533131](https://github.com/auenkr/temporal-rs/actions/runs/53232533131) | `0cbe004d7` | Failed: the eval expected an execution for a deleted target |
| [Evals 53238766039](https://github.com/auenkr/temporal-rs/actions/runs/53238766039) | `52824e03c` | `scheduler_handoff_ready` passed |
| [Evals 53238775438](https://github.com/auenkr/temporal-rs/actions/runs/53238775438) | `52824e03c` | `scheduler_closed_target` failed: overdue start, see above |
| [Evals 53243814885](https://github.com/auenkr/temporal-rs/actions/runs/53243814885) | `8de5d951f` | `scheduler_closed_target` failed: a longer wait did not help |
| [Evals 53247649325](https://github.com/auenkr/temporal-rs/actions/runs/53247649325) | `114250e54` | `scheduler_handoff_ready` passed |
| [Evals 53247635961](https://github.com/auenkr/temporal-rs/actions/runs/53247635961) | `114250e54` | `scheduler_closed_target` passed, differences unchanged |
| [Checks 53247637115](https://github.com/auenkr/temporal-rs/actions/runs/53247637115) | `114250e54` | Format, go vet, default and fixture Clippy and server checks, 45 fixture tests and 534 History tests passed (10 ignored) |
| [Evals 53247662462](https://github.com/auenkr/temporal-rs/actions/runs/53247662462) | `114250e54` | `scheduler_claim_go_target`: one job passed; the other passed its comparison but failed the fence count |
| [Evals 53251579899](https://github.com/auenkr/temporal-rs/actions/runs/53251579899) | `257e18256` | `scheduler_claim_go_target`: one job passed; the other passed its comparison and the fence count but failed the source count |
| [Evals 53255071819](https://github.com/auenkr/temporal-rs/actions/runs/53255071819) | `662c93474` | `scheduler_claim_go_target` passed, both jobs |

The fence count required exactly one `scheduler recovery fenced` line. Rust
fences again when it refuses to publish because the source changed meanwhile,
which is safe. The script now allows one repeat per logged refusal.

The source count had a related mistake. It searched for `scheduler source `
anywhere in a line, so it also counted the logged error `scheduler source
changed before publication`. It now matches only the `bound` and `revoked`
marker lines. Replayed on the logs of four job runs, the corrected checks accept
all four, the old pattern fails the two with a refused publication, and a log
with one marker removed is still rejected.

These two checks in `evals/scripts/production-matrix.sh` are the only code
changes after `114250e54`, so the other results at that commit still apply.

### Sending a start that has no target yet

`scheduler_missing_target` asks when a start without a target may be sent. A
missing target alone does not answer that: the start may never have been sent,
or its target may have been deleted or expired.

**Evidence.** Every owner commits attempt 1 before it sends a start. A stored
attempt of 0 or -1 therefore proves that nobody has sent it. Attempt 1 written
by Go proves nothing, because Go does not store whether the call followed.

**Permit.** Rust records one `eval_scheduler_permit` row per start
(`scheduler_grant/permit.rs`, feature `eval-scheduler-chain`, opt-in
`EVALS_SCHEDULER_PERMIT=1`, schedules `chain-buffer-fresh-*`):

1. The transaction that raises the attempt from 0 or -1 to 1 first writes a
   `fresh` row with the schedule run, request, target, shard, range and record
   version. A start new to the record qualifies only if it is manual, because
   only those have a random request ID.
2. Before the call, one transaction locks the current source and changes the row
   to `issued`, with the task generation and request digest. An older range,
   version or run cannot do this, and a second use changes no row.
3. An `issued` start is never sent again. Only target history can prove its run.

A `fresh` row is usable at the range that wrote it or the next one. Each new
owner raises the range, so a larger gap means that another owner, possibly Go,
may have sent the start.

**Result.** "Pending" means kept without a run ID. All cases ran with pinned Go
alone, and with Rust followed by a return to Go.

| Case | Rust | Go |
|---|---|---|
| Never sent | sent once | sent once |
| Process stopped before using the permit | sent once by the next owner | sent once |
| Response lost, then restarted | original run recorded | original run recorded |
| Paused owner resumes after its successor | original run recorded, late write rejected | same |
| Another workflow already has the ID | dropped | dropped |
| Process stopped after using the permit, before the call | pending | sent |
| Go owned the shard in between | pending, `gap` | sent |
| Made sendable by Go | pending, `unwitnessed` | sent |
| Response lost, target deleted | pending | second run created |
| Response lost, target closed and expired | pending | second run created |
| Response lost, ID reused by another workflow | pending | dropped |

Rust wrote 10 `fresh` rows, used 9 and made 7 successful calls, one per
request. The other two used permits are the process lost before the call and
the ID that was already taken. The two starts without a usable permit were
refused on every delivery by each later Rust owner, and never sent by Rust.

**Protocol boundary.** Stock Go cannot give the same guarantee:

* It neither writes nor reads permits, and sends every start that has no run
  ID. After the return it sent the three never-created starts that Rust had
  refused, and created second runs for the deleted and expired targets.
* Request IDs only deduplicate against a run that still exists.
* A start that Go made sendable stays ambiguous for Rust, even if Go never
  sent it.

Rust may take over from Go, but a return to Go is only safe once no start is
pending. The next section connects permits to the handoff gate above.
Registration stays disabled.

**Limits**

* Safety costs progress. After any error except "already started" by another
  request, the start is ambiguous and stays pending. That includes a short
  Frontend outage. The next section shows one way to resolve it.
* Two quick restarts, or a range renewal in between, also end in `gap`.
* A start that is already sendable when a schedule is created or imported by
  Rust gets no permit.
* An expired target delivers its result before its run ID is recorded. The
  dispatcher then rejects the start before it reaches the permit, so that case
  is covered by the missing call, not by a refusal marker.
* The permit and the schedule are separate commits. A failed schedule commit
  leaves an unused row, which needs a later record version before it is usable.
* Owners ran on one host and one database. Only the paused owner overlapped.
  Reuse of a schedule ID is covered in the next section.
* The table has no cleanup or access control.

**Found on the way.** Rust History rejects a signal to a workflow that has a
completion callback (`a write requiring the CHASM runtime`), while Go accepts
it. The scenario closes workflows through workflow tasks instead. This gap is
not fixed here.

| Run | SHA | Result |
|---|---|---|
| [Evals 53261048746](https://github.com/auenkr/temporal-rs/actions/runs/53261048746) | `6e5b9eddc` | Go passed; Rust stopped at the signal described above |
| [Evals 53264866937](https://github.com/auenkr/temporal-rs/actions/runs/53264866937) | `400a2a52d` | `scheduler_missing_target` passed |
| [Evals 53275172206](https://github.com/auenkr/temporal-rs/actions/runs/53275172206) | `400a2a52d` | `scheduler_claim_go_target` passed, both jobs |
| [Evals 53275175126](https://github.com/auenkr/temporal-rs/actions/runs/53275175126) | `400a2a52d` | `scheduler_closed_target` passed, checks unchanged |
| [Evals 53275177808](https://github.com/auenkr/temporal-rs/actions/runs/53275177808) | `400a2a52d` | `scheduler_handoff_ready` passed, checks unchanged |
| [Checks 53264867948](https://github.com/auenkr/temporal-rs/actions/runs/53264867948) | `400a2a52d` | Format, go vet, default and fixture Clippy and server checks, 48 fixture tests and 534 History tests passed (10 ignored) |

### Permits and the planned return to Go

`scheduler_permit_handoff` runs the permit fixture with both opt-ins,
`EVALS_SCHEDULER_PERMIT=1` and `EVALS_SCHEDULER_RECONCILE=1`, and asks the same
handoff question as `scheduler_handoff_ready`.

**Settled permits.** A permit is `settled` once its outcome is known: the exact
run, or no run if another workflow had the ID. Rust stores this after the call
or the proof and before the schedule records it. An outcome never changes. A
start that Go made sendable has no permit, so only a proof from history can
settle it.

**Gate.** With permits on, the reply is
`unrecorded=N unresolved=N mismatched=N permits=N`. A handoff needs all four to
be zero:

* `unrecorded`: starts of this schedule without a run ID, including those that
  still wait for their leader.
* `unresolved`, `permits`: open records and unsettled permits of all schedules.
* `mismatched`: recorded runs that differ from the settled or resolved run.

Rows of a closed or replaced schedule run do not count, because nobody sends
its starts. This needs the stored current row; if the schedule is merely absent,
its rows still block.

With both opt-ins, a start refused as `gap` or `unwitnessed` is looked up in
history and gets a durable `unresolved` record. It is still never sent.

**Result.** Owners ran one after another.

| Case | Gate | Resolution |
|---|---|---|
| Waiting for its leader | refused | sent once after the leader closed |
| Response lost by Rust | refused | run proven from history |
| Made sendable by Go, response lost | refused | run proven from history |
| Fresh permit, then three more Rust owners | refused, `gap` | exact start sent by an operator, then proven |
| Permit used, process lost before the call | refused | same |
| ID taken by another workflow | refused only for the other open starts | settled without a run |
| Schedule deleted and created again by Go | old rows ignored | new start sent once with its own permit |

The recreated schedule had the same schedule ID and the same request ID. The
used permit of the deleted run neither blocked the gate nor allowed a call.
An operator start with the right IDs but another input stayed `unmatched` and
kept the gate shut until that run was deleted. After the handoff, Go sent
nothing again within 15 seconds and every recorded run stayed the same.

**Limits**

* A refused start needs an operator who sends the exact request, or a proof of
  its run. The fixture has no tool for it; the scenario builds the request.
* This build turns off Rust's start admission (`eval-scheduler-start`), so
  History accepted the altered operator start. Only the later proof caught it.
* Deleted or expired targets of this prefix cannot be resolved. An early result
  stops the dispatcher before the permit, so exported evidence is not read.
* Rust cannot delete a schedule with pending starts. Go deleted it here.
* A permit whose schedule commit failed stays `fresh` and blocks the gate. The
  next section describes how it is renewed or closed.
* The gate is a check, not a fence. Go ignores it, and an unplanned takeover is
  as unsafe as before. Production registration is unchanged and disabled.
* All owners ran on one host and one database.

| Run | SHA | Result |
|---|---|---|
| [Evals 53282192151](https://github.com/auenkr/temporal-rs/actions/runs/53282192151) | `9768438f0` | Go passed; Rust passed every gate check, then stopped because the scenario expected History to reject the altered operator start |
| [Checks 53282192215](https://github.com/auenkr/temporal-rs/actions/runs/53282192215) | `9768438f0` | Only the format job failed |
| [Evals 53286226652](https://github.com/auenkr/temporal-rs/actions/runs/53286226652) | `23ad8de8a` | `scheduler_permit_handoff` passed |
| [Evals 53286229544](https://github.com/auenkr/temporal-rs/actions/runs/53286229544) | `23ad8de8a` | `scheduler_missing_target` passed, checks unchanged |
| [Evals 53286232354](https://github.com/auenkr/temporal-rs/actions/runs/53286232354) | `23ad8de8a` | `scheduler_handoff_ready` passed, checks unchanged |
| [Evals 53286235158](https://github.com/auenkr/temporal-rs/actions/runs/53286235158) | `23ad8de8a` | `scheduler_closed_target` passed, checks unchanged |
| [Evals 53286281240](https://github.com/auenkr/temporal-rs/actions/runs/53286281240) | `23ad8de8a` | `scheduler_claim_go_target` passed, both jobs |
| [Checks 53286227267](https://github.com/auenkr/temporal-rs/actions/runs/53286227267) | `23ad8de8a` | Format, go vet, default and fixture Clippy and server checks, 48 fixture tests and 534 History tests passed (10 ignored) |

### A permit whose schedule commit failed

The permit and the schedule are separate commits, so either can survive alone.
`scheduler_permit_recovery` loses the schedule commit at four points and then
replaces the owner. Both opt-ins are on. `EVALS_FAIL_SCHEDULER_COMMIT=1` selects
the point from the ID, `chain-buffer-fresh-commit-<point>-`. For three points it
advances `executions.db_record_version` after the permit write, so the real
conditional write fails. For `readied` the write succeeds and the caller gets an
error.

**When a start may be sent or closed**

| Stored state | Next owner |
|---|---|
| `fresh`, start never readied | The leader callback is delivered again. Rust renews the permit and sends once. |
| `fresh`, start readied, at most one range later | Send once. |
| `fresh`, start has a run of another owner | Close the permit with that run. |
| `fresh`, start gone from the record | `retired`: nobody will send it, its outcome is unknown. |
| `fresh`, start readied, a range skipped | Refused as `gap`. Only history can settle it. |
| `settled` with a run, not recorded | Look the run up and record it. No call. |
| `settled` without a run, not dropped, at most one range later | Drop it without a call, even if the ID is free now. |
| The same, a range skipped | Refused as `gap`: an owner in between may have sent it. |
| `issued` | Never closed this way. The call may have created another run. |

**Closing obsolete permits.** The handoff check closes the `fresh` permits of the
schedule it is asked about, in one transaction with the source locked at the
exact range and version. It requires a later record version than the permit's,
because the lost commit could otherwise still arrive. Permits count globally, so
ask every schedule once and then again.

**Mismatch.** A permit `settled` without a run only says that its own call
created nothing. A run that Go created later is no mismatch.

**Result.** Owners ran one after another.

| Lost commit | Next owner | Outcome |
|---|---|---|
| Ready | Rust | permit renewed, sent once |
| Ready, stored but reported as failed | same Rust | sent once |
| Record of the run | Rust | same run recorded, no second call |
| Drop, then the other workflow closed | Rust | dropped, no call |
| Ready | Go | Go's run; permit closed with it |
| Ready, ID taken | Go | Go dropped it; permit `retired` |
| Record of the run | Go | Go's repeated request returned the same run |
| Drop, then the other workflow closed | Go | Go created a run; gate opens |
| Ready | Go, reply lost | refused as `gap` and blocked, then proven from history |
| Drop, then the other workflow closed | Go, reply lost | same |

The gate refused while any start was open. After the handoff Go sent nothing
again within 15 seconds. Go has one commit and no permit, so its baseline runs
the same starts and owners without the faults.

**Different from Go.** If a drop fails and the ID becomes free, pinned Go sends
the start again and may create a run. Rust completes the drop. Each start has at
most one run either way, but the outcome depends on the next owner.

**Limits**

* The faults are injected, except that three of them fail in the real
  conditional write. No database outage or lost connection was tested.
* An `issued` permit whose run only Go recorded stays blocked until history
  proves that run. There is no operator tool to close it.
* A `retired` permit does not say whether the start was sent.
* The limits of the previous section still hold: the gate is no fence, Go
  ignores it, and all owners shared one host and one database. Production
  registration is unchanged and disabled.

| Run | SHA | Result |
|---|---|---|
| [Evals 53293126364](https://github.com/auenkr/temporal-rs/actions/runs/53293126364) | `59f8d545a` | `scheduler_permit_recovery` passed; 10 lost commits, 7 permits used, 4 runs created by Rust, 2 permits closed, 2 starts refused |
| [Evals 53303280802](https://github.com/auenkr/temporal-rs/actions/runs/53303280802) | `59f8d545a` | `scheduler_permit_handoff` passed |
| [Evals 53303289643](https://github.com/auenkr/temporal-rs/actions/runs/53303289643) | `59f8d545a` | `scheduler_missing_target` passed |
| [Evals 53303298617](https://github.com/auenkr/temporal-rs/actions/runs/53303298617) | `59f8d545a` | `scheduler_handoff_ready` passed |
| [Evals 53303307144](https://github.com/auenkr/temporal-rs/actions/runs/53303307144) | `59f8d545a` | `scheduler_closed_target` passed |
| [Evals 53303315737](https://github.com/auenkr/temporal-rs/actions/runs/53303315737) | `59f8d545a` | `scheduler_claim_go_target` passed, both jobs |
| [Checks 53293127071](https://github.com/auenkr/temporal-rs/actions/runs/53293127071) | `59f8d545a` | Format, go vet, default and fixture Clippy and server checks, 50 fixture tests and 534 History tests passed (10 ignored) |
### What still blocks registration

* **Missing targets.** Rust sends a start without a target only if its own
  permit shows that it was never sent. All other missing targets are refused,
  and only evidence that the run existed can resolve them. Go has no such rule.
  Closed targets are resolved only on the grantless fixture path above; the
  grant path still adopts running first runs only.
* **Shared protocol.** Go only creates targets and reads decisions. It issues
  no grant, so Go and Rust owners do not yet share a decision protocol.
* **Concurrency and trust.** Owners ran one at a time on one host. Concurrent
  cross-host recovery and independent trust domains are untested. Certificates
  were replaced across a restart, not rotated live.
* **Storage.** Production needs restricted database roles, per-generation
  keys, and retention across deletion and ID reuse. The table holds one row.
* **Request normalization.** Only the fixture's request shape is compared.

Registration remains disabled by default.

## Internode service identities and cross-process decision reads

[scheduler_claim_owner_tls 53184995092](https://github.com/auenkr/temporal-rs/actions/runs/53184995092)
passed at `4fbb45adf7ba4aca3689ce73f2ce43f9d249e4cd`. The earlier
[run 53180213450](https://github.com/auenkr/temporal-rs/actions/runs/53180213450)
stopped at the unrelated negative database guard. Keep its TLS flag empty;
only the isolated Go baseline and Rust History candidate use this profile.

The harness issues a short-lived CA and separate service, observer and probe
certificates in a private runner temporary directory. The CA key stays in
memory. The standard internode TLS configuration supplies the server and
routed History client credentials. Public Frontend settings are unchanged.
In this mode the instrumented owner checks the verified RPC peer leaf pin,
not a caller-provided role. History can request a rearmed decision; a
separate Go observer can read only a resumed decision. No process HMAC key
is shared. TLS authenticates the response; the returned digest correlates
the challenge, decision, shard and current range, not a portable signature.

* Go → Rust retry success: issuer 43270, recovery 44047, observer verified
  shard 3 range 8. Rust → Go exhaustion: issuer 44777, recovery 45475,
  observer verified shard 1 range 8. Both rejected a CA-valid probe with
  the wrong role and a stale digest from the approved observer.
* The target version and lease confirmation survived replacement. Both
  mixed chains matched pinned Go, retained dormant intermediate callbacks,
  rejected changed input/policy and broken links, and closed exactly once.

The separate Go process is a read-only test client, not a Go grant issuer.
The two shards still share one active History process at a time. This does
not prove concurrent cross-host recovery, credential rotation, or independent
trust domains. Production also needs a shared decision protocol, restricted
database roles and per-generation keys, atomic creation or missing/closed
target reconciliation, retention across deletion and ID reuse, and complete
request normalization. Registration remains disabled by default.

## Routed owner attestation and durable target reconciliation

[scheduler_claim_mixed_retry 53175122718](https://github.com/auenkr/temporal-rs/actions/runs/53175122718)
passed all four comparisons at `5aa013d707263491cf592a62ab0b55bcaae2e76e`.
The scheduler-reconciled.txt artifacts each had one confirmation, for shard
pairs 1 → 4, 2 → 1, 4 → 3 and 3 → 4. Each issuer was replaced before
recovery. Go/Rust and Rust/Go authored attempts 2 and 3; both eventual
success and exhausted failure matched their all-Go controls. Duplicate
delivery and restart retained one action and one terminal outcome.

In the committed PostgreSQL fixture, the target releases its pointer and
execution leases before requesting an attestation via the server's routed
History client. The scheduler DescribeSchedule route selects the shard from
the namespace and schedule ID in the grant callback. Only the instrumented
handler recognizes the binary lookup metadata. HMAC-SHA256 binds the request
to a fresh challenge, grant digest and route. The response binds that
challenge to the owning shard and range after checking the current run and
ownership. Invalid signatures and signed stale digests were rejected.

Recovery rereads the reserved execution, original start event and standby
registration. A PostgreSQL transaction locks the published source generation
and version, both shard ranges, target pointer and target execution version
before confirming the unexpired replacement lease and recording the target
version. A stale target version failed before valid confirmation. The
persisted confirmation was checked after process replacement and Go replay.

This authenticates **same-process** shard owners using a random key that
does not survive restart. It does not authenticate independent hosts or Go
issuers. Go controls and handbacks use ordinary APIs, not the private proof.
Production still needs managed service identities and key rotation, a shared
Go/Rust decision protocol with restricted roles and per-generation keys,
reconciliation for missing or already closed targets, retention across
deletion and ID reuse, and complete request normalization. Initial creation
is not atomic with publication. Default registration remains disabled.

## Terminal timeout exhaustion and fenced source publication

[Focused scheduler_claim_timeout_exhaustion](https://github.com/auenkr/temporal-rs/actions/runs/53162881347)
passed both comparisons at `6b30aaea0483618daa0befc76de9099071373f13`.
Pinned Go and the two mixed candidates followed 65 + 5 + 5 + 3 events.
Go/Rust/Go and Rust/Go/Rust authored the first run timeout retry, workflow
continuation and application retry. Rust handled the last timeout in both
candidates. The continuation selected a 45-second run timeout. Attempts
were 1 → 2 → 1 → 2; the last run scheduled its task after one second of
backoff, never started it, and timed out at maximum attempts without a
successor. No intermediate callback fired. One exact timeout outcome on
the original action survived duplicate delivery, restart and Go handback.
Missing/stale links, altered input/policy and one-page reads were rejected.

The opt-in PostgreSQL fixture now locks the shard range, current scheduler
pointer and matching execution version with FOR SHARE in the same transaction
as initial grant insertion or rearm. The range is captured before reconstructing
the request. Rearm checks the fresh source version, not the original grant's
lower bound. Both scheduler-publication.txt artifacts showed shard 1 advancing
from range 3 to 5, source versions 8 → 11 and 9 → 12, with each generation
unchanged. Wrong range, prior record version and unrelated run probes had
to miss before either write. These checks are not a concurrent takeover test.

The locks end at publication, not target creation. Production still requires
authenticated owner routing and restricted roles, a shared Go/Rust protocol
and multi-generation decision keys, atomic target commit or reconciliation
after ownership loss, deletion and ID reuse retention, and complete request
normalization. This is a single-slot loopback Actions fixture only. No
production registration, default behavior or lookup budget was enabled or
expanded.

## Timeout retry receipts and original grant binding

[Focused timeout traversal](https://github.com/auenkr/temporal-rs/actions/runs/53153348373)
passed at `0faf0d0ac56618b119690647a06fed3750f91274`.
[Grant binding and restart probes](https://github.com/auenkr/temporal-rs/actions/runs/53158393696)
passed at `4509bfb29b07243ebdf2b55fa512fefc2abb4877`. Both used
`scheduler_claim_timeout_retry`, four isolated comparisons with pinned Go.

* Read **all** events: the close-only API can rewrite a retrying timeout
  into a continuation. The first run naturally timed out after three minutes
  with 62 signals, a scheduled task and no worker. The timeout carried an
  in-progress retry link. Its successor had the exact server-generated
  start-to-close failure, not the scheduler's terminal timeout payload.
* Go/Rust/Go and Rust/Go/Rust sequentially authored the timeout retry,
  Continue-As-New and application retry. Attempts were 1 → 2 → 1 → 2;
  both retry tasks honored the one-second backoff. All three intermediate
  callbacks stayed dormant. Across 65 + 5 + 5 + 5 events, the original
  scheduler action received one success or one exact exhausted application
  failure after lease transfer. This is not terminal timeout exhaustion.
* The receiver and sender now compare the first persisted start with the
  grant's workflow type, queue, input, retry policy, run timeout and callback.
  Do not compare successors to the first input: a continuation may change it.
  Separate restarts rejected a missing forward link, stale predecessor,
  changed decision input, changed decision retry policy and a one-page
  lookup. Probes change only in-memory observations. Normal replay retained
  the receipt. Limits remain 16 runs, 1,024 events, 65 pages and 8 MiB total.

This checks a committed registration, not authority to issue one. The isolated
single-slot SQL decision is not a shared Go/Rust owner protocol. Production
still needs authenticated owner routing, atomic fencing of source generation
and publication, target reconciliation, retention across ID reuse, and shared
normalization beyond the tested start fields. Registration remains disabled.

## Rust-authored Continue-As-New and renewed retry budgets

Batch 11 base `52050a59d6000f02494306739e541dd0c78eb695`. The opt-in grant
fixture now copies the validated standby scheduler callback into a workflow
continuation. The successor gets a fresh registration request ID but keeps
the original scheduler token. Closing the predecessor must not schedule
that callback. This uses the existing chain feature, committed SQL fixture
and target prefix; production registration and chain-wide limits are unchanged.

* [scheduler_claim_rust_continue](https://github.com/auenkr/temporal-rs/actions/runs/53145499134)
  at `5b61af8d408249d26eb89aaec1f02fa733e18d67`: Rust continuation then Go
  retry produced 1 → 1 → 2; Go retry then Rust continuation produced 1 → 2 → 1.
  Each matched its pinned Go control and delivered one success across 75 events.
* [scheduler_claim_reset_exhaustion](https://github.com/auenkr/temporal-rs/actions/runs/53149727331)
  at `8f9b897df6bc15a140fe9bf20d9f4e5b780254bc`: with maximum attempts two,
  Go/Rust/Go and Rust/Go/Rust authored retry, continuation and retry. Both
  matched Go's 1 → 2 → 1 → 2 across 80 events. Both retries respected one
  second of backoff. The last failure preserved the application details,
  reported maximum attempts reached and had no successor.

All four candidates kept intermediate callbacks on standby with attempt zero,
rejected missing and stale links and retained one original action through
SQL lease transfer, sequential restarts and duplicate delivery. This does
not establish timeout-retry receipt traversal or production registration.

## Retry and Continue-As-New in one scheduled chain

Focused `scheduler_claim_retry_continue` [Actions run 53092615509](https://github.com/auenkr/temporal-rs/actions/runs/53092615509)
passed both orders at `84e76f769`. The pinned Go controls authored both links.
With sequential History swaps, Go Continue-As-New then Rust retry produced
attempts 1 → 1 → 2; Rust retry then Go Continue-As-New produced 1 → 2 → 1.
The continuation explicitly carries the retry policy but clears the prior
failure. Retry starts carry the exact failure, and both mixed retry tasks
were scheduled after the one-second backoff deadline.

Each chain retained the first run ID, predecessor links and original buffered
action. Intermediate callbacks stayed on standby at attempt zero. Across SQL
lease transfer and restarts, the 65 + 5 + 5 events yielded one final success;
missing and stale links were rejected. No runtime, registration or lookup
limit changes were needed. Rust authoring Continue-As-New is not tested here.

## Mixed-author workflow retries

Focused `scheduler_claim_mixed_retry` [Actions run 53088667106](https://github.com/auenkr/temporal-rs/actions/runs/53088667106)
passed all four cases at `e56d32bbf`: Go then Rust and Rust then Go authoring
attempts 2 and 3, each with eventual success and exhausted failure against
pinned Go controls. `SwapHistory` stops the prior owner before starting the
next. The order names identify who issued each successor, not who fired its
backoff timer. Across eight mixed successors, persisted task scheduling was
1.909087–3.581095 ms after the one-second backoff deadline; task starts linked
to their scheduled events and were never earlier. This is not a latency bound.

Both intermediate callbacks stayed on standby with zero attempts. The original
action remained pending through the 65- and 5-event histories. Each candidate
rejected missing and stale links on restart, then retained one final outcome
and one action across lease recovery and replay. No runtime change was needed;
the lookup limits and disabled production registration remain unchanged.

## Rust-authored workflow retries

Focused `scheduler_claim_retry` [Actions run 53084443987](https://github.com/auenkr/temporal-rs/actions/runs/53084443987)
passed both success and exhaustion at `c4db7229b`. After SQL lease transfer,
sequential Rust History owners authored attempts 2 and 3 in the candidate;
pinned Go authored both in the control. Both lanes showed 65 and 5 events
on the two pending runs, standby callbacks with zero attempts, matching
forward/back links, retry initiators and continued failures. The last five
events contained exactly one close. Success or the exact exhausted failure
survived restart and duplicate delivery as one action on the original run.
Both candidates rejected missing and stale links on independent restarts.

Previously only timeout retries copied standby scheduler callbacks. A failed
retry must leave the old callback dormant and register its successor under
the new create request ID while preserving the original `sched-auto-` token.
This path requires the instrumented chain feature, committed PostgreSQL
fixture and grant workflow prefix. Lookup budgets and production registration
are unchanged. The earlier Go-authored mixed comparison is recorded below.

## Workflow retry receipt chains

Focused `scheduler_claim_retry` [Actions run 53080864279](https://github.com/auenkr/temporal-rs/actions/runs/53080864279)
passed `retry_success` and `retry_failure` on `0088a1ca6`. Pinned Go authored both
retry links in each lane. Attempts one and two failed with `IN_PROGRESS` (65 and
5 events); both callbacks remained standby at attempt zero, with the original
buffered start unchanged and no scheduler result. Go in the baseline and Rust
in the mixed lane closed attempt three (5 events) with success or the exact
application failure and `MAXIMUM_ATTEMPTS_REACHED`, without another successor.

After SQL lease transfer, the mixed reader follows the original grant across
all 75 events, checking the successor against mutable state, predecessor,
retry initiator, incremented attempt, policy, continued failure and callback.
Separate Rust restarts rejected missing forward and stale backward links in
both cases. Duplicate and conflicting deliveries left one action under the
original run ID and one terminal result through the final Go restart.
The 16-run, 1,024-event, 65-page and 8 MiB bounds remain chain-wide. This
does not test Rust creating retry successors or enable production registration.

## Continue-as-new receipt chains

Focused `scheduler_claim_continue` [run 53075454493](https://github.com/auenkr/temporal-rs/actions/runs/53075454493)
on `6d59eb5b5` passed pinned Go and mixed History. Go issued two real
continue-as-new transitions in each comparison. After mixed lease transfer
43748 → 44500 the chain was `b6557155-66a6-46bd-9098-68fc10cb2b17` →
`22e82f68-bce4-4a75-9a00-19e552cb894d` → `bc28bfea-aeac-4ddb-bc2d-451763322dcd`.
The first two callbacks remained standby with zero attempts. The original
action stayed pending without a result, including during an early completion
probe while the final run was open. Rust closed the final run. Go takeover,
Rust restart and final Go Describe preserved one result against the original
action and first run. Nine successful evidence reads each covered 75 events
(65 + 5 + 5) on shard 1 in six pages.

Go carries the registration forward with a new local callback request ID.
The opt-in reader checks the original action token in each start, the first
run, each predecessor, the continued-as-new event and mutable-state successor,
and the final task run. Separate Rust restarts suppressed a forward link and
substituted a stale predecessor in memory; both exact replays failed without
changing the result. These probes do not corrupt stored history.

At most 16 distinct runs share 1,024 events, 65 pages and 8 MiB. Each must
have a single non-reset history branch. This verifies reading Go-created
continuations, not creating them in Rust, following retries or enabling
production registration.

## Failed, canceled and timed-out history receipts

Focused `scheduler_claim_outcomes` [run 53070911187](https://github.com/auenkr/temporal-rs/actions/runs/53070911187)
on `c98ed5335` passed all three pinned Go and mixed History comparisons.
Each 65-event history contained exactly one terminal event. Failure and
cancellation used 60 signals and four pages; natural three-minute run timeout
used 62 signals and five pages. The lease transfers were 37725 → 38365,
36744 → 37403 and 35244 → 35975 respectively.

The reader requires matching persisted status and terminal attributes. It
forwards the original application failure, wraps the original cancellation
details in the Go canceled failure, and uses Go's internal timeout failure
for terminal timeout. A successor run is not evidence of a terminal result.
The eval compares the whole failure proto, absent success, status, close time,
single target and final Go Describe across Rust → Go → limited Rust → Rust → Go.

An early success without a close event failed before mutation. A fresh Rust
process with a one-page budget rejected conflicting success specifically for
page exhaustion, leaving the original failure intact. Normal readers then
accepted exact duplicate delivery and rejected stale evidence. The limit
probe exercises the real reader with a reduced budget, not a 65-page history.
This remains opt-in, single-branch instrumentation; production registration
is disabled and its defaults are unchanged.

## Paginated completion evidence at 64 and 65 events

Focused [run 53067163428](https://github.com/auenkr/temporal-rs/actions/runs/53067163428)
on `d985517fa` passed both `scheduler_claim_committed` jobs. Go sent 59 or
60 real signals before worker polling. The independent SDK history walk on
final Go takeover counted exactly 64 or 65 contiguous events, one completion,
and the original payload and close time for both pinned Go and mixed History.

The 64-event target `c39911d7-ee1c-432a-b43f-ed6797b86634` used shard 3
after lease transfer 34632 → 35347. The 65-event target
`2b8a9619-2bbe-4959-b7c5-354bc9559b31` used shard 4 after 34762 → 35487.
Each artifact recorded seven reconstructions across Rust replacements, all
reading four pages. Persistence pages count batches rather than events. The
open target was rejected before completion; stale timestamp, schedule run,
action and conflicting result probes left the completed action unchanged.

The reader now requests 16 nodes per page, checks event ID and version across
pages, and retains only the start attributes and terminal event between reads.
Limits are 1,024 events, 65 reads and 8 MiB of reported persistence bytes.
An incomplete stream, repeated token or empty nonterminal page fails closed.
The live eval exercises missing terminal evidence, not corrupted storage.
Single-branch success only; registration and production defaults are unchanged.

## Completion reconstructed from Temporal history

Focused `scheduler_claim_committed` [run 53063766165](https://github.com/auenkr/temporal-rs/actions/runs/53063766165)
on `199d2cab4` supersedes the fixture receipt below. The grant now supplies
only routing and decision identity, not a completion. The receipt column is
gone. Before locking the scheduler, the receiver computes the target shard,
reads the exact execution through Temporal's execution manager and checks
the current version history, contiguous events, create request, original
run and start callback. The terminal event supplies the payload and close
time. Neither callback RPC data nor a sender-written result is authoritative.

Issuer 34056 transferred to 34746. Rust logs 13 and 15 independently read
event 5 on shard 4 for `378ab705-9ac4-41e3-8977-b8ed206b1aee` (four and three
reads, including negative probes). The open target lacked close evidence and
was rejected before mutation. Stale schedule run, action and timestamp, and
a conflicting result were rejected. Rust → Go → Rust → Go preserved one
completion and its original payload, as did the pinned Go comparison.

This path is opt-in instrumentation, not production registration. It only
accepts successful, single-branch, non-reset executions of at most 64 events
in a single page. Durable history is real; the epoch-two routing grant and
sequential owner model are still fixtures. Go does not enforce this check.

## Trusted completion after lease transfer

Focused `scheduler_claim_committed` [run 53059138033](https://github.com/auenkr/temporal-rs/actions/runs/53059138033)
on `ffc10b98c` passed pinned Go and mixed History. The existing completion RPC
does not establish which target run closed. In the instrumented PostgreSQL
fixture, History publishes the exact completion from its validated physical
callback task and loaded workflow key after releasing the target lease. The
resumed decision binds namespace, target workflow/run, action request and
the original callback (including scheduler ID and scheduler run). The receiver
matches the receipt and checks the buffered start under the scheduler lease.
Caller-supplied operation tokens do not establish target identity.

After lease transfer 38488 → 39190, an early RPC carrying the correct target
run but no receipt was rejected without changing the action. The publisher
rejected a different target run before publishing `sched-auto-b339738f-2736-5378-a49f-1b4a8acf785f`
for `fede17ed-06e2-4624-8649-c68968f181c0`. Rust → Go → Rust → Go accepted
exact duplicates, retaining one completion with its original payload and
close time. Rust rejected stale action IDs and conflicting late results with
InvalidArgument; pinned Go acknowledged late conflicts without changing state.
These outcomes agree on persisted state, not on RPC status.

This tests delayed redelivery, not a delayed first delivery. Only the selected
Rust fixture trusts the isolated database writer. Go does not consult the
receipt. This is not runtime sender authentication, multi-tenant authorization
or production registration; production defaults remain unchanged.

## Competing database claims and expired confirmation

Focused [run 53055639427](https://github.com/auenkr/temporal-rs/actions/runs/53055639427)
on `8046b0134` passed `scheduler_claim_committed` with pinned Go and mixed
History. Go compares the retry and replay outcome, not the lease protocol.
Only the disposable Rust candidate races two PostgreSQL transactions. Both
read the same issued decision before either conditional update. Backend
6868 won and 6869 lost. The loser could not confirm even while the winning
lease was live and both connections shared History PID 34483.

After the target committed, History crashed without confirming. PostgreSQL
clock time established expiry of the three-second lease. Go advanced the
source from 11 to 12 without replacing transfer 3145734. Fresh Rust PID
35228 rejected confirmation with the correct but expired credentials before
rearming, then separately rejected the old epoch and old holder against the
live replacement. Epoch 2 reached resumed. The lease and grant artifacts
show one creation and three Rust replays of `c44dc466-c97f-4ff2-a8eb-d64ed0078cc7`.

History owners never overlap. Session and process IDs are fixture identifiers,
not authenticated credentials. This tests a single decision and one lease
replacement, not arbitrary renewal, multi-host leadership or atomic target
publication. Production registration remains disabled.

## Target committed before source confirmation

Focused `scheduler_claim_committed` run [53052600768](https://github.com/auenkr/temporal-rs/actions/runs/53052600768)
on `6132edc05` passed pinned Go and mixed History. Only the mixed fixture
crashes Rust after target creation and before replying. At crash, PID 32413
left one reserved execution `8c8ffc9b-eced-4854-9bdd-c6b57a1659be` on shard 4
and zero confirmed actions on shard 1. Go patched version 10 to 11 without
changing transfer 3145737 or the target count. Earlier run 53049710077 exposed
a pre-commit-only zero-target assertion; both paths now require the count to
remain unchanged through that patch.

Fresh Rust PID 33100 rejected the old claim, stale transfer and older source
version. Only a rearmed decision matching the complete request, reserved run
and persisted registration could transition to resumed. A missing target
cannot take the creation path during this recovery. The matrix required one
creation and three Rust replays for one request/run. Go confirmed one action
with zero remaining budget; later Rust and Go replays kept the same target.

This is a selected crash point with sequential processes, not automatic
discovery of ambiguous commits or concurrent owner fencing. Production
registration remains disabled.

## PostgreSQL claim recovery across fresh processes

[Focused scheduler_claim_postgres 53044307385](https://github.com/auenkr/temporal-rs/actions/runs/53044307385)
passed at `c30d250a0`. This choice runs the pinned Go retry baseline and
the mixed claim crash with an interim Go patch. Only the candidate creates
`eval_scheduler_grant` in the disposable loopback Actions database
`temporal_rust_history`. No production schema or default changes.

The instrumented History process stores one serialized grant and the
reserved target UUID. Conditional updates compare the phase, original
bytes and reservation. The phases are issued → claimed → rearmed →
resumed. No grant directory is supplied. This path bypasses the local
ACTIVE mutex and reads PostgreSQL for recovery, claim and replay.
The initial holder must exit before the harness starts recovery. A
different issuing and recovering PID is checked in SQL and against the
actual processes. PIDs are fixture evidence only.

* Issuer 49856 died with zero targets after claiming the run. Transfer
  3145735 survived the Go patch. Rust recovered at source version 10
  after issuance at 8. The patch itself advanced the row from 9 to 10.
* Recovery process 50421 rejected the inactive claim, older snapshot and
  wrong transfer ID before rearming. Altered input failed. Scheduler
  shard 4 produced exactly one target on shard 1 with the reserved run
  `9fbfae44-c851-4018-aed8-6ef6c624897f`. Two Rust replays and Go
  takeover kept that run. The stale generation and missing target failed.
* [First comparison 53039222703](https://github.com/auenkr/temporal-rs/actions/runs/53039222703)
  missed attempt three after recovery. Use the recovered dispatch time
  for the jitter check. In the passing run the deadline was 26.24 seconds
  after dispatch but 32.61 seconds after the pre-crash watermark. The
  previous check counted downtime against the 27-second retry cap.

The processes run sequentially on one runner. The fixture does not test
concurrent independent shard hosts or a distributed trust boundary.
Production needs authenticated owner identities, restricted database
roles, a key per scheduler generation and request, ownership fencing
atomic with publication, and an atomic target commit or reconciliation
after ambiguous outcomes. The resumed state precedes target commit.
Repeated crashes there, grant retention, deletion and Go participation
in claim transitions remain open. Production registration stays disabled.

## Owner-side shadow comparison

At `aa06b5dba`, `resolve_scheduler_transfer` reads the loaded run's Invoker
node under `eval-scheduler-chain`. It requires a single logical execute
transfer, reconstructs the CHASM task without queue input, and reuses
the sender's validation and request builder. It checks for a unique
pending attempt due at the Invoker watermark. Before lease release, the
sender compares the owner, task identity and complete request with the
queue path. A mismatch affects the eval result only. The receiver gate,
production defaults and outbound fixture path are unchanged.

[Feature Clippy 52951074242](https://github.com/auenkr/temporal-rs/actions/runs/52951074242)
passed with warnings denied and no formatter diff after removing a
redundant trigger struct default found by the first check.
[Focused Evals 52951091886](https://github.com/auenkr/temporal-rs/actions/runs/52951091886)
passed `scheduler_timer_queued` on PostgreSQL, one iteration. Both mixed
handover sequences matched the Go baseline's FIFO, budget and start counts.
The artifact's `scheduler-shadow.txt` and History logs showed:

* After Go→Rust takeover, three timer observations found no eligible
  transfer while the Go-written waiter was blocked. After release,
  `06-history-rust.log` matched `sched-auto-f42e8ad9-8581-5e0b-a5af-93e79a851f62`
  to Frontend run `f8a4d128-3c1b-4929-917d-3dab43463204`.
* Before Rust→Go takeover, `07-history-rust.log` matched leader
  `sched-auto-ef52c7b1-4ed2-5883-b261-b49d469af843` to Frontend run
  `07d609dd-c4d9-44cb-86db-4503ea9ba3d7`. Each request retired exactly
  once in updated mutable state after acknowledgment, before persistence.

The negative controls use copies. They advance backoff beyond the watermark,
substitute another owner run ID, change the task transition, and alter
target or input while keeping the callback. No forged RPC is sent.
This does not exercise a real deletion/recreation race or a fresh database
read after acknowledgment. The released waiter's transfer was generated
under Rust ownership. The following probe covers an already-generated Go
transfer. Receiver activation still depends on the cross-owner contract above.

## Taking over a persisted Go transfer

[Focused Evals 52957893696](https://github.com/auenkr/temporal-rs/actions/runs/52957893696)
passed `scheduler_predispatch` at `f87abd3f8` on PostgreSQL, one iteration.
The Go overlay blocked before acceptance. The harness verified zero target
executions, paused the schedule and matched the physical queue row to the
live Invoker task by run, component creation transition, type, path,
destination, task transition and offset. The first Rust process lost the
start reply before writing. A second SQL read found the same physical
protobuf and live logical task. A fresh Rust process recovered the result.

Both `06-history-rust.log` and `07-history-rust.log` resolved the same
Go-written identity before dispatch:

* Scheduler run `01a2cbfc-52fb-7473-a186-db940c803c3a`, transfer `2097154`,
  failover version 0, transition count 1, offset 1.
* Request `sched-auto-d5c5ada2-1640-5051-8408-6697bc87319d` produced one
  target run `0649ffeb-6f8f-4d86-8c97-691744647326` across repeated RPCs.

Only the second Rust process logged retirement, exactly once. Under the
post-commit lease, the resolver no longer selected the request and
`scheduler_dispatch` returned zero starts for the original physical task.
This uses the actual task reference, without synthesizing a stale transition
or sending another RPC. It tests revalidation, not queue redelivery.
An independent PostgreSQL read confirmed the original Invoker still existed
and had no live execute task. Physical queue cleanup can lag retirement.

[Initial baseline 52955466908](https://github.com/auenkr/temporal-rs/actions/runs/52955466908)
exposed a difference in retry bookkeeping. Go can advance the attempt and
replace the physical transfer before inspection. In the passing baseline,
task `2097153` became `3145731` on the same Invoker with a newer logical
transition. The request and target run stayed fixed. The harness permits
that change only for Go with an advancing attempt and task identity.
Go also ended with one target and no live execute task. The Rust fixture
kept attempt 1 across the injected loss. These checks cover identity and
retirement, not identical retry timing. New Rust observations remain
behind `eval-scheduler-chain`. Public callback registration is unchanged.

## Physical redelivery after the scheduler commit

[Focused Evals 52965759902](https://github.com/auenkr/temporal-rs/actions/runs/52965759902)
passed `scheduler_predispatch` at `84df83591` on PostgreSQL, one iteration.
After the earlier lost start reply, the recovery owner committed its
Invoker update. The eval then withheld the transfer queue acknowledgment.
It read the unacknowledged physical row from PostgreSQL, restarted History
and required the new executor to process that task on queue attempt 1.
The test neither inserts a queue row nor invokes the handler directly.

* Rust kept Go transfer `2097155` (transition 1, offset 2) and request
  `sched-auto-39213e5d-e4cc-59a0-85b4-3a7935a08489`. The held physical
  protobuf still equaled Go's original. All starts returned target run
  `8528fe24-500e-45f6-b1a0-1ea485b9cb3d`. The persisted Invoker attempt
  stayed at 1. Process 46551 retired the request once and withheld the
  queue acknowledgment on executable attempt 3. Process 46636 loaded
  the same task on executable attempt 1 and returned an empty dispatch.
  See `rust_history-logs/07-history-rust.log` and `08-history-rust.log`.
* Go advanced to Invoker attempt 2, replacing task `2097153` with
  `3145731` for request `sched-auto-646a56e2-5151-57be-842f-f5fc7cf7a540`.
  Process 38376 committed and held the replacement. Process 38481 saw
  both physical IDs as stale. The target remained
  `01a2cc28-f73f-7c63-93f2-844c2a6f4bbd`.

The queue attempt resets on restart independently of the persisted
Invoker attempt. Both runs retained exactly one execution, action count 1,
zero budget, the same scheduler root and recorded start, and no live
execute task. The replay process did not dispatch another start. This
checks stale delivery after retirement, without requiring immediate row
deletion or identical retry bookkeeping.

[First baseline 52962248628](https://github.com/auenkr/temporal-rs/actions/runs/52962248628)
showed why inspecting the internal CHASM error text at the Go executor
failed. `ChasmEngine.convertNotFoundError` maps it to a scheduler-specific
NotFound. Check that mapped error together with the exact persisted
Invoker and a successful read of its retired state. The Go overlay tracks
which handler actually recorded a start. Rust injection is compiled only
under `eval-scheduler-chain` and selected by the scheduler run ID.

## Repeated lost start responses and Go handback

The fault boundary determines which counter advances. In the previous
queue test, `06-history-go.log` recorded a connection error before the
dropped replies. Go's `InvokerExecuteTaskHandler.startWorkflows` classifies
transient RPC errors and computes backoff. `recordExecuteResult` advances
the Invoker attempt and persists the deadline. An injected failure after
the handler has assembled successful starts but before the CHASM write
instead retries the queue task. Physical task replacement alone cannot
identify which fault occurred.

`scheduler_transfer_retry` returns Unavailable inside the start client
after a successful Frontend response on each of the first three owners.
The real target exists throughout. On the eval-only paused, single-action
`chain-reverse-retry-` path, Rust now captures the attempt under the lease,
uses the configured start retry policy, rechecks ownership, logical task,
request and attempt, and persists a processBuffer timer. Advancing the
Invoker watermark at the deadline creates a replacement transfer.
[Run 52970696892](https://github.com/auenkr/temporal-rs/actions/runs/52970696892)
also exposed an earlier generator wake that rejected pending retry state.
The scoped guard permits that wake with zero budget while leaving the
Invoker deadline in control of eligibility.

[Focused Evals 52974880362](https://github.com/auenkr/temporal-rs/actions/runs/52974880362)
passed at `2d4d2721a` on PostgreSQL. Pinned Go and Go→Rust→Rust→Go each
persisted attempts 2, 3 and 4, then committed on attempt 4. At every
handover the exact pending protobuf and one timer survived, with no
live execute task during backoff. The processing watermark reached each
prior deadline before the next attempt. With an 18s initial interval
and 27s cap, delays measured from the watermark were 16.30s, 24.05s and
25.95s on Go and 15.95s, 26.54s and 22.54s in the mixed run.

In the mixed run, transfer IDs advanced from `2097153` to `3145735`,
`4194315` and `5242891`. Both Rust processes resolved the persisted
request `sched-auto-69518a30-abf7-5582-b531-b2d58fb122d5`. Go recovered
target `01a2cc73-f532-79d2-9657-6fc8e8f24131` with one action, zero budget
and one target execution. Completion and late-result checks passed.
[Scoped Clippy and formatting](https://github.com/auenkr/temporal-rs/actions/runs/52974970759)
passed after formatting the generator condition on the runner. The same
formatting was applied afterward. Production registration and dispatcher
gates remain unchanged. This case does not cover terminal errors, retry
exhaustion, multiple simultaneous pending actions or arbitrary schedules.

## Terminal start rejection and transfer exhaustion

[Focused Evals 52980701391](https://github.com/auenkr/temporal-rs/actions/runs/52980701391)
passed `scheduler_transfer_limit` at `c417f6451` on PostgreSQL, one
iteration each for pinned Go and Go→Rust→Rust→Go History. Go Frontend
counted start RPCs independently of the History transfer logs. The
existing Rust retry policy matched Go, so only eval code changed.

* For terminal rejection, the Go seed returned Unavailable before the
  first RPC to hand over a durable pending retry without a target.
  The next owner made one RPC. Go Frontend injected InvalidArgument for
  `sched-auto-d3ac98ee-8a3e-582b-a9d8-a5502c562e77` in the mixed run.
  Rust dropped the start. A Rust restart and Go takeover found no
  buffered start, timer, execute task, additional RPC or target.
* For exhaustion, the client lost each successful start response. The
  Go seed lost one, the first Rust process lost four and the restarted
  Rust process lost five. At restart the pending attempt was 6 with
  the original retry deadline. Each failure retained one processBuffer
  timer and no eligible execute task. After call 10 the Invoker persisted
  attempt 11 and waited through its final backoff. It then retired the
  start without making call 11. The subsequent Go owner found the same
  empty Invoker and ten total RPCs. The initial and maximum delay were
  both 13 seconds before jitter.

The exhausted request `sched-auto-53c14d41-0237-5d7a-acf0-6f38b42470a1`
produced exactly one target, `01a2cc91-31a6-7cb9-926f-6bbaa1ddafb4`.
The target stayed open. Its single callback kept its original registration
and standby status with zero delivery attempts. This exercises transfer
failure, not callback delivery or eventual closure of that target. In
both cases selection consumed the only budget slot and no successful
start was acknowledged, so action count and remaining budget stayed zero.
The tracked-start feature guard and production defaults are unchanged.

## Closing a target after the Invoker has given up

[Focused Evals 52985386184](https://github.com/auenkr/temporal-rs/actions/runs/52985386184)
passed `scheduler_transfer_limit` at `698932013` on PostgreSQL, one
iteration each for pinned Go and mixed History. The existing Rust behavior
matched Go. Pinned Go's `Scheduler.HandleNexusCompletion` acknowledges an
unrecognized request ID. Rust's `scheduler::handle_completion` returns
`Ok(false)` in that case, so History releases the lease without updating
the scheduler. A successful callback delivery therefore does not imply
that the scheduler recorded the workflow's result.

The eval first verified that attempt 11 had retired the transfer, Go had
reloaded the empty Invoker and the original target callback remained on
standby. A worker then completed the exact target and returned its expected
payload. In the mixed run, Rust History delivered the callback for target
`01a2ccb2-28b8-7a66-b651-8cf02e39b95d` and request
`sched-auto-2bb48542-5c2b-5f12-aa42-abf33b553522` at
`15:24:47.015478968 UTC`. The persisted callback retained its registration,
succeeded on attempt one and had no pending timer or side-effect task.
Its full state remained identical after a Rust restart and Go takeover.

Each owner also accepted a conflicting completion replay using the
original callback token. These direct receiver probes were separate from
the single automatic delivery. PostgreSQL retained an empty Invoker and
no last success or failure. The final Go description showed a paused
schedule with zero actions, no running or recent workflow and zero
remaining budget. Both Frontend artifacts counted ten start RPCs and
the database contained exactly one target. No production change was needed.

## Failure, timeout and cancellation after start retry exhaustion

[Focused Actions run 52990860997](https://github.com/auenkr/temporal-rs/actions/runs/52990860997)
passed at `160b8f7ad`. The `scheduler_exhausted_outcomes` matrix ran
three PostgreSQL cases against pinned Go and mixed History owners
(Go → Rust → Rust → Go). All six Frontend logs showed ten start RPCs
for one target per case. After ten lost responses, attempt eleven
retired the Invoker without another RPC or a budget refund.

Before closure the target remained running through restart and takeover
with its original callback on standby at zero attempts. Under Rust the
failure case issued a nonretryable application failure and cancellation
used the workflow command `CancelWorkflowExecution`. Both checked the
close event and payload. External cancellation requests remain untested
here. The timeout case let the three-minute run deadline expire without
a worker or retry policy and checked that no successor started.

Each callback succeeded on its first automatic delivery with no pending
callback task. Its complete persisted state, including delivery time,
survived Rust restart and Go takeover. Each owner accepted a conflicting
late success on the original token. PostgreSQL still showed an empty
Invoker and no last result or failure. Final Go Describe showed zero
actions, zero remaining budget and no running or recent actions.
Production code and trusted receiver registration guards were unchanged.

## External cancellation after start retry exhaustion

The focused `scheduler_external_cancel` case sends a run-specific
`RequestCancelWorkflowExecution` through Go Frontend after retirement.
[Run 52996606449](https://github.com/auenkr/temporal-rs/actions/runs/52996606449)
passed pinned Go but Rust rejected the write with `a write requiring the CHASM runtime`.
Under `eval-scheduler-chain` only, Rust now uses the existing scheduler
overlap validation for client cancellation of the retry-limit fixture.
It checks the namespace and exact run and requires a single standby
scheduler callback. Production defaults and receiver registration stay gated.

[Run 53001787177](https://github.com/auenkr/temporal-rs/actions/runs/53001787177)
passed at `26e8707de`. The target remained running with zero callback
attempts until worker acknowledgment. After History restarted, history
contained exactly one cancellation request with the supplied identity
and reason. The worker then canceled with the expected details.

Pinned Go and mixed owners each retained ten start calls, one target,
zero actions and zero budget. The mixed callback succeeded once at
17:10:33.006603599 UTC on 2026-12-31. Rust restart, Go takeover and
conflicting success replays preserved its full state and delivery time.
The retired Invoker stayed empty and final Go Describe showed no running
or recent actions.
