# Buffered signals when the active History owner becomes passive

Base 4c4ff3482, Go 6f1263af4e13f70502187053004d4680d582e043.
In Go service/history/workflow/mutable_state_impl.go an active-to-passive
transition flushes a started task at the last write version only when
there are buffered events. LoadMutableState in workflow/context.go
persists that active change before beginning again. Using the new epoch
for the buffered events would misattribute the old owner's inputs.

Rust already stages the task failure, buffer drain and reschedule.
The new stream path persists that transaction with the old version and
its HistoryV2 replication task before handling the competing branch.
Fork handling recognizes paired failover failures linked to the same
scheduled and started task. The old suffix must contain identified
signals between the failure and reschedule. Outbound conversion can
read that retained branch if the active pointer has already switched.
The new active owner is responsible for reapplying the signals.

[Initial comparison](https://github.com/auenkr/temporal-rs/actions/runs/52562299578)
at dbecfb22d failed before either arm reached failover. Standby history
was unavailable at the shared task check. The fixture now uses the
existing four-shard replication ACK barrier before starting the run.
This resolved the setup failure without changing the 90-second checks.
The initial failure alone does not identify why the prefix was missing.

[Paired comparison](https://github.com/auenkr/temporal-rs/actions/runs/52564817284)
at 3e0226c5d passed on separate disposable PostgreSQL instances with
one shared build. See the buffered-owner artifact, go/control.log and
sender/control.log. Both formatting diffs were empty.

| Former History | Run | Reverse task held | Observed wire cursor |
| --- | --- | --- | --- |
| Go | 01a2c2ab-7c78-7df9-b95c-a0b311104a0c | 1048586 | 1048592 |
| Rust | af08c670-9e92-4811-89cf-839cb044c911 | 1048586 | 1048592 |

Both peers shared schedule 2 and start 3. SQL decoded the two original
buffered signals, including request IDs and input. After promotion the
relay released the new owner's failure batch. The Rust former owner
logged “flushed former owner signals before fork” for the run above.
On both databases the current pointer joined a seven-event execution
with an empty buffer, two signals, schedule 5 and no started task.
Both retained the 7@1 branch. Its actual history nodes contained failure
4, signals 5 and 6, then schedule 7. Public histories agreed on 3@1,7@2
with failure 4, schedule 5 and signals 6 and 7. Both failures referenced
schedule 2 and start 3 with FailoverCloseCommand. The same checks passed
after a graceful cold restart of the former History process.

Scope is a Go new owner with Go Frontend, Matching and Worker and legacy
HistoryV2 settings. The fixture does not prove a Rust new owner, mixed
buffer types, a crash between commits, durable source ACK progress or
which side of the branch switch served the outbound queue read. The
manual-only wrapper replaces the tested branch trigger. When integrating
with the started-task flush change, keep both load checks under one
lease. The buffered case handles the current sender epoch and the other
case handles an earlier sender epoch.

## Rust as the promoted owner

[Run 52567131131](https://github.com/auenkr/temporal-rs/actions/runs/52567131131)
at 972d1a55d on top of 5e887e4af covered the two remaining combinations.
The same Go Frontend, Matching, Worker and PostgreSQL checks ran in both
arms. Each restarted **the promoted Rust History** on the same database
after convergence. The earlier Go-promoted controls restarted the former
owner. Those controls used the earlier revision and were not repeated.

| History change | Workflow run | Promoted History PIDs |
| --- | --- | --- |
| Go to Rust | 01a2c2b6-9174-7442-9351-8ec9f2c69c16 | 24599 → 24818 |
| Rust to Rust | 83fc5516-3e4a-4d1e-9226-b1a0dcd5b573 | 25280 → 25521 |

In each case the relay held task 1048586 and observed cursor 1048592.
SQL proved both inputs were buffered behind the started task before
promotion. The retained v1 suffix was failure 4, buffer-one 5, buffer-two
6, schedule 7. The v2 winner was failure 4, schedule 5, buffer-one 6,
buffer-two 7. Both signal attributes, including request ID, identity
and payload, matched the original inputs. The entire seven-event current
history was equal across clusters and restart. Both databases kept the
original branch and had no residual buffer.

Go namespace registration sets the initial version separately from the
failover list. The special first-promotion check requires a stream from
the peer owning that initial version, a single recorded promotion to
the current local epoch, a valid signal-only flush and the exact shared
start and schedule link in persisted history. Ordinary former epochs
still require failover history. A matching pending winner accepts the
ordered signals and original branch in one current-run mutation. An
existing fork requires exact stored batch verification.

No forced duplicate source delivery, crash inside the write, mixed
buffer, advanced winner or live Update registry was tested. The run
does not attribute which load staged the promoted task failure. The
final commit applies the Actions rustfmt output and restores a manual
owner selector. That selector was not separately dispatched.

## Forced duplicate on the replacement stream

[Paired run 52569019442](https://github.com/auenkr/temporal-rs/actions/runs/52569019442)
at 493c162bc on f6a2e7452 passed in one build on two disposable PostgreSQL
instances. Go 6f1263af4e13f70502187053004d4680d582e043 sent the original
signal flush to promoted Go and Rust History. No service edits. The
buffered-owner artifact contains go/control.log and receiver/control.log.

The forward relay forwarded all batches unchanged and withheld the first
ACK covering task 1048597. Both clusters had already converged. Before
and after stopping the promoted process the SQL shard 1 reader for
cluster 2 still had inclusive minimum 1048576. Stream 2 delivered the
same task ID and protobuf HistoryTaskAttributes as stream 1, including
the original events 4–7. The payload digest matched within each run.

| Promoted History | Run | PIDs | Withheld | Forwarded after restart | Persisted after restart |
| --- | --- | --- | --- | --- | --- |
| Go | 01a2c2c0-ef57-7afc-a072-0483d4b679eb | 25815 → 26041 | 1048598 | 1048606 | 1048606 |
| Rust | 01a2c2c1-3ab2-75c2-b69a-db1e3edcf4b1 | 26599 → 26837 | 1048598 | 1048606 | 1048598 |

The durable cursor must pass the task. Its sampled value may trail the
wire ACK. The reverse stream's task 1048586 is a separate observation.
After the checkpoint passed, all history_node rows in both trees matched
the pre-restart snapshots, including branch, node, transaction, xmin,
ctid and data. Public replay still matched all seven events. SQL showed
an empty buffer, the two branch tips, schedule 5 and two signals. The
winner kept buffer-one then buffer-two at 6 and 7, the old branch at
5 and 6. No history rewrites or duplicate signals were observed.

This tests a graceful cold restart after commit with an ACK withheld.
It does not exercise a Rust sender, process death during the commit,
or a changed duplicate payload. The manual selector adds duplicate
alongside the two earlier modes. The tested push trigger was removed
without another dispatch.

## Forced duplicate from Rust History

[Run 52570828972](https://github.com/auenkr/temporal-rs/actions/runs/52570828972)
at 0d37dabd5 on ce5cc5135 passed on separate disposable PostgreSQL
instances using one build. The Go revision was unchanged. The two
previous Go sender arms were not repeated. No service code changed.
The buffered-owner artifact contains sender/control.log for the Go
receiver and sender-rust/control.log for the Rust receiver.

The fixture checks both History executable paths and restarts the
promoted process using its original binary. The former restart selector
would have launched Rust for a promoted Go receiver in sender mode.

| Promoted receiver | Run | Rust sender PID | Receiver PIDs | SQL before | SQL after |
| --- | --- | --- | --- | --- | --- |
| Go | 9cc734d7-b96b-4076-83f0-964147b1ca3d | 28614 | 28710 → 28991 | 1048591 | 1048606 |
| Rust | ae7bf906-be3c-4ef8-abc7-928d4c4fe0ae | 29405 | 29506 → 29760 | 1048590 | 1048598 |

In both runs the relay withheld 1048606 on stream 1. The durable
reader stayed behind task 1048597 through receiver shutdown. Stream 2
delivered that task again with identical HistoryTaskAttributes and
matching payload digest within each run. The forwarded ACK was 1048606.
Both durable inclusive minima passed the task. The Rust receiver sample
covered it by one even though later wire progress was already visible.

Both history trees matched their pre-restart SQL snapshots byte for
byte including physical row identities. The canonical seven events,
old signal positions 5 and 6, new positions 6 and 7, original request
IDs and payloads, empty buffers and current pointers survived replay.
This covers graceful receiver replacement after commit. It leaves
sender restart, changed payloads and mid-transaction crashes untested.
The final manual selector is duplicate-rust. The tested push trigger
was removed without repeating the comparison.

## Restart the sender with the ACK withheld

The sender-restart selector keeps promoted Rust History running and
replaces the former owner's History process with the same binary.
The sender is stopped gracefully after convergence and before the
reader can durably acknowledge the buffered task. The relay compares
the complete HistoryTaskAttributes and task ID on the second stream.
Read-only SQL checks the original task bytes before and after shutdown,
the shard lease, persisted reader position and both history trees.

[First run 52573241004](https://github.com/auenkr/temporal-rs/actions/runs/52573241004)
at b9d13047c passed the Rust sender arm. The Go sender reacquired shard
1 from cursor 1048576. The receiver logged 45 source-version rejections
and the 90-second replay check timed out before the buffered task reached
the relay again. Registration can omit epoch 1 from failover history.
The earlier first-promotion proof only covered the signal flush itself.

The receiver now uses read-only verify_replay for the initial workflow
start, workflow task schedule and start. This requires the configured
initial peer version, local ownership of the single recorded promotion,
stream delivery, no reset base or successor, matching version ancestry
and exact stored events on the current branch. It cannot append events.
The separate buffered batch validation still applies.

[Paired run 52575352037](https://github.com/auenkr/temporal-rs/actions/runs/52575352037)
at 423cca9f3 passed with the same timeout. The buffered-owner artifact
contains receiver/control.log and sender-rust/control.log.

| Sender | Run | Sender PIDs | Fixed Rust PID | SQL before | SQL after |
| --- | --- | --- | --- | --- | --- |
| Go | 01a2c2df-f838-79dd-b0b9-2840915c11e2 | 25284 → 25637 | 25386 | 1048576 | 2097152 |
| Rust | b93c784d-c08f-44f7-8377-bbbe362faa02 | 26121 → 26460 | 26225 | 1048589 | 1048598 |

The Go sender replayed tasks 1048582 (events 1–2) and 1048588 (event 3).
Receiver logs confirm both stored-prefix checks. Both senders replayed
task 1048597 (events 4–7) on stream 2 after reacquiring range 2 from 1.
The forwarded ACK reached 2097152 for each. Both durable cursors passed
the task. All physical history rows on both clusters were unchanged,
and both public histories retained exactly two ordered signals.

The task row was still present at both final samples. No cleanup timing,
abrupt crash, changed payload rejection or Go receiver result is inferred.
The final commit restores manual dispatch without rerunning the pair.

## Abrupt sender exit before durable acknowledgement

[Actions 52577194925](https://github.com/auenkr/temporal-rs/actions/runs/52577194925)
passed at 79713a327 with pinned Go 6f1263af4e13f70502187053004d4680d582e043,
separate disposable PostgreSQL fixtures and Rust promoted in both arms.
The manual selector is `sender-kill`. The format patch was empty.

| Sender | Run | Sender PID | Fixed receiver | Durable cursor before and after | Relaunch to observed ACK |
| --- | --- | --- | --- | --- | --- |
| Go | 01a2c2eb-739a-73de-8a9a-b84625b43772 | 28590 → 28930 | 28694 | 1048576 → 2097152 | 7.345 s |
| Rust | 323be4e1-5561-48b2-80d6-401b74d85cc6 | 30754 → 31112 | 30855 | 1048591 → 2097152 | 4.192 s |

The relay withheld the first ACK. After confirmed SIGKILL and before
relaunch, the source task bytes and cursor remained unchanged. Both
senders reacquired range 2 from 1 and redelivered task 1048597 (events
4–7) with identical payload on stream 2. Go also replayed the prefix
1–2 and 3. Both physical trees were unchanged. After cold restart and
again after observation, both histories had seven events with the two
signals in order and no duplicates.

### Natural cleanup observed separately

Read-only SQL samples measured from the first verified durable ACK
found the Go row present at 54.407 s and absent at 55.445 s. Rust
still had the unchanged row at 150.024 s despite the advanced cursor.
Cleanup is observational and retention emits a warning. The successful
recovery check does not establish cleanup parity or indefinite retention.

Go's service/history/replication/task_processor_manager.go periodically
range-completes below the minimum reader bound with a one-minute default
and 0.15 jitter. Rust's History replication handler persists reader state.
The corresponding cleanup interval is declared in dynamic configuration,
but inspection found no equivalent periodic consumer for replication.
Check that path before attributing retention to crash recovery. No
synthetic deletion, tuning, Go receiver or production change was involved.
The manual-only workflow restoration and carry onto b4d3a0548 were not
rerun. The four affected paths matched a1ec7cbff on that base.

## Periodic replication cleanup with a lagging reader

[Actions 52584033658](https://github.com/auenkr/temporal-rs/actions/runs/52584033658)
passed at 7051893dc on b4d3a0548 plus 2645b7fd4. Manual selector
`cleanup` requires retention and natural removal. Both format patches
were empty. The pinned Go sender and Rust sender each replicated to
a fixed promoted Rust receiver in separate disposable PostgreSQL fixtures.

| Sender | ACK withheld and bytes retained | Source streams before → after SIGKILL | Last present → first absent after observed durable ACK |
| --- | --- | --- | --- |
| Go | 73.280 s | 1, 2 → 3 | 49.502 → 50.529 s |
| Rust | 73.253 s | 1 → 2 | 59.787 → 60.815 s |

Both senders replayed task 1048597 with identical HistoryTaskAttributes
within each run. The first verified durable cursor was 1048598 and the
final one was 2097152. Both public histories retained two ordered signals
and physical history rows stayed unchanged through removal. No synthetic
deletes or cleanup interval changes. The samples bound removal time,
and the first verified ACK can be later than its actual commit.

Rust starts one cancellation-aware loop per acquired global namespace
shard, using the existing shard interval and jitter (one minute, 0.15).
As in Go task_processor_manager.go, the exclusive deletion bound is the
minimum of the safe high watermark and the first unread ID of every
mapped enabled remote reader. Missing scopes or invalid shard mappings
stop progress. Rust additionally caps the bound at the stored shard
checkpoint and checks owner and range before deletion. This can delay
cleanup when shard writes are throttled. Only successful range completion
advances the local progress marker. The focused unit test covers missing
and lagging readers, disabled peers, fan-out, fan-in and the high watermark.
The live pair used one remote cluster each. Multiple simultaneous remote
clusters, tiered streams and ownership races during deletion remain untested.

[52580518781](https://github.com/auenkr/temporal-rs/actions/runs/52580518781)
stopped at a test borrow error.
[52581791201](https://github.com/auenkr/temporal-rs/actions/runs/52581791201)
showed Rust removal but failed the Go relay and formatting gates.
Go logged a stream liveness timeout while the ACK was withheld. The
cleanup probe now verifies exact pre-kill reconnects while continuing
to withhold the ACK and requires another exact delivery after exit.
Manual trigger restoration and this note were not rerun.

## Live cleanup with two remote readers

[Actions 52587598561](https://github.com/auenkr/temporal-rs/actions/runs/52587598561)
passed at ff09154bb on 64f86f8ec with an empty Go format patch. Select
`multi-cleanup` for this case. The existing two-cluster controls remain
separate. Each sender had its own disposable PostgreSQL instance with
three cluster database pairs. Go was pinned to 6f1263af4e13f70502187053004d4680d582e043.
Both remote History services ran Rust. Replica (cluster 3) connected
directly. The standby (cluster 2) relay forwarded tasks unchanged and
withheld only ACKs covering the second workflow start on shard 1.

| Sender | Earlier task removed | Target retained | Hold observed | First observed absence after both durable ACKs |
| --- | --- | --- | --- | --- |
| Go | 1048582 | 1048590 | 72.011 s | 26.737 s |
| Rust | 1048581 | 1048589 | 73.022 s | 38.047 s |

A single read-only SQL statement sampled both task rows and the shard
checkpoint. Both rows were initially present. With both starts already
applied at both receivers, replica advanced to 1048592 and standby
remained at 1048584. The earlier row disappeared while the target
retained its original bytes. This demonstrates active cleanup behind
the slower reader. After releasing the relay, both durable cursors
reached 1048592 while the target was still present. The target then
disappeared naturally. Both workflows still had matching two-event
histories on all three clusters with frontend redirection disabled.

Times are observations sampled about once a second, not cleanup SLAs.
This covers a delayed acknowledgement on one of two equal-shard-count
peers, without a sender restart, peer removal, or topology change.
No synthetic writes, range deletes by the eval, or timer changes.
The manual dispatch restoration and documentation were not rerun.

## Unequal shard counts and a lagging mapped reader

[Actions 52591957663](https://github.com/auenkr/temporal-rs/actions/runs/52591957663)
passed at 783ed735c on 5ae827dcc. Manual selector `unequal-cleanup`.
The format patch was empty. Each arm used its own disposable PostgreSQL
instance, with active 4, standby 8 and replica 2 History shards. Go
6f1263af4e13f70502187053004d4680d582e043 handled all live streams.

Source shard 1 maps to standby shards 1 and 5 and replica shard 1. Both
starts hashed to standby shard 5. Only that reader's covering ACK was
withheld. Both recipients had applied both starts. In each arm the
sibling and replica cursors reached 1048592 while standby shard 5
remained at 1048584. A single SQL snapshot sampled all three durable
cursors and the two source rows. Earlier work was reclaimed while the
pending target retained its exact bytes.

| Cleanup owner | Prefix removed | Target retained | Hold | Target first observed absent after observed ACK |
| --- | --- | --- | --- | --- |
| Go throughout | 1048580 | 1048588 | 72.329 s | 32.013 s |
| Rust at ranges 2 and 4 | 1048582 | 1048590 | 72.306 s | 56.055 s |

The Rust arm started with Go source PID 19605. Rust PID 20098 acquired
range 2 with both rows present and removed only the prefix. Go PID
21810 reacquired range 3 with the target still present, then the relay
released real acknowledgements. Rust PID 21986 acquired range 4 with
all three cursors at 3145728 and the target still present. Rust removed
it naturally. Both workflows matched across all three clusters after
cleanup. Times include sampling delay and, in the Rust arm, the final
handoff. They do not compare cleanup throughput.

Live unequal-shard replication remains unsupported in Rust. The receiver
in temporal-server/src/services/history/replication.rs logged
`replication requires equal shard counts` for both peers. The sender
in temporal-history/src/handler/replication.rs also requires equal shard
counts and IDs. The test preserved these checks and used real persisted
Go checkpoints for the Rust cleanup observations. It did not exercise
Rust stream routing, synthesize progress, tune cleanup or delete rows.
Manual dispatch restoration and this note were not rerun.

## Live mapped HistoryV2 streams with pinned Go

The earlier unequal-shard limitation is lifted for compatible HistoryV2
streams in this change. The manual `mapped-live` selector runs Go to
Rust and Rust to Go without changing owners. Each arm uses its own
disposable PostgreSQL instance, four source shards, eight standby shards
and two replica shards. Go is pinned at 6f1263af4e13f70502187053004d4680d582e043.

[52594940192](https://github.com/auenkr/temporal-rs/actions/runs/52594940192)
at ba0d6d082 passed both handler tests and both live comparisons, then
failed the final format gate. The Go patch was empty. The Rust patch
wrapped one workflow_shard call. Applied that patch verbatim and
[52597378862](https://github.com/auenkr/temporal-rs/actions/runs/52597378862)
at 5af5b1dc7 passed rustfmt with the live job skipped. No repeated live
matrix. The final change restores manual dispatch and records results.

The receiver maintains a stream per local and remote shard pair. It
checks source and destination hashes before applying HistoryV2 events
and sends progress only after the batch commits. The sender checks both
IDs against the configured counts and maps each workflow to its target
shard before sending payloads. Sibling readers advance over filtered
tasks independently. Nonpositive or nondivisible counts, invalid pairs,
unsupported unequal-shard task types and unsupported ACK modes remain
guarded. The focused tests cover invalid pairs, rewinds and unsent ACKs.

| Source → receivers | Prefix 1 → 1 | Held 1 → 5 | Independent 3 → 7 | Hold | Observed removal after ACK |
| --- | --- | --- | --- | --- | --- |
| Go → Rust | 1048582 | 1048588 | 1048581 | 72.381 s | 18.616 s |
| Rust → Go | 1048581 | 1048589 | 1048581 | 72.322 s | 28.936 s |

IDs are local to each source shard. The relay matched standby stream
headers to workflow hashes. Replica shard 1 received work from source
shards 1 and 3. Source shard 3 persisted progress beyond its task for
standby readers 3 and 7 and replica reader 1 during the hold. Source
shard 1 retained cursor 1048584 for standby 5 while standby 1 and replica
1 reached 1048592. The prefix disappeared and the target remained
byte-identical. After release the slow reader reached 1048592 with the
target still present. Both targets disappeared on later samples. All
three workflow histories matched across the three clusters with
redirection disabled. The Go sender also redelivered its target after
a reconnect. These are sampled intervals, not latency guarantees.

This verifies workflow starts with transition history disabled. It does
not establish unequal-shard activity sync, CHASM state transfer, recovery
from missing history, tiered sender ACKs or dynamic topology changes.

## Mapped SyncActivity

[52600509693](https://github.com/auenkr/temporal-rs/actions/runs/52600509693)
at a3dbbf945 passed Go to Rust and Rust to Go with empty format patches.
Manual selector `mapped-activity` reuses the 4/8/2 topology and scopes
the lag gate to the first SyncActivity carrying the expected heartbeat.
[52598043318](https://github.com/auenkr/temporal-rs/actions/runs/52598043318)
showed both directions on the wire but the SQL lookup encoded the UUID
text. The corrected query encodes the 16-byte run ID.

Both arms persisted the expected run-specific heartbeat at event 5,
attempt 1 on source/standby/replica shards 1/1/1, 1/5/1 and 3/7/1.
Read-only activity_info_maps checks matched details, heartbeat time,
schedule time, stamp and version before releasing the withheld ACK and
after cleanup. Local five-event histories matched across all clusters.
Multiple task IDs can carry the same latest heartbeat. This tests state
convergence and cursor safety, not one send per heartbeat.

| Source | Prefix removed | Held task | Slow cursor | Hold | Observed removal after ACK |
| --- | --- | --- | --- | --- | --- |
| Go | 1048600 | 1048623 | 1048620 | 72.954 s | 24.322 s |
| Rust | 1048598 | 1048623 | 1048601 | 72.962 s | 29.558 s |

Sibling and replica cursors reached 1048626 while shard 5 lagged.
Source shard 3 independently persisted progress beyond 1048598.
All three shard 1 readers reached 1048626 before observed removal.
This extends only the existing SyncActivity conversion and apply paths.
No retry, failover or standalone transition is inferred. The manual
trigger restoration and documentation were not rerun.

## Mapped standalone activity SyncVersionedTransition and Verify

[52603520661](https://github.com/auenkr/temporal-rs/actions/runs/52603520661)
passed at be26468d9 on d8ab16020, including both format checks and the
handler tests. Manual selector `mapped-standalone` enables transition
history only in this disposable case. The 4/8/2 topology used Go
6f1263af4e13f70502187053004d4680d582e043 opposite Rust in each direction.

The relay observed initial state and transition 2 on routes 1→1, 1→5
and 3→7. Standby and replica had committed the initial root before the
source sent the heartbeat. On the first covering ACK from standby 5,
the relay disconnected without forwarding that ACK. Both sources
redelivered task 1048587 after reconnect.

| Source → receivers | Streams | Redelivery | Held | Removal observed after durable ACK |
| --- | --- | --- | --- | --- |
| Go → Rust | 2 → 3 | Verify | 73.018 s | 27.999 s |
| Rust → Go | 4 → 5 | Sync with heartbeat state | 72.033 s | 25.964 s |

The Rust receiver logged `verified covered standalone transition` for
run 01a2c376-b432-7053-a701-b29cc26cf0f5 at count 2. The Rust sender
replayed run b7ad6055-12ca-43bb-aaff-bc80fff9f802 with the same task
ID and the expected LastHeartbeat node. Neither direction required
synthetic progress or manual deletion. Standby 5 held cursor 1048586
while standby 1 and replica 1 advanced to 1048588. The earlier task
1048581 disappeared while the pending row retained its original bytes.
Independent shard 3 readers progressed beyond their task 1048581.
All three source shard 1 readers passed the target before removal.

Before release and after natural cleanup the LastHeartbeat rows were on
the expected shards, had failover version 1 and transition count 2, and
matched the source payload and timestamp. Local Describe with redirection
disabled reported a single heartbeat on all three clusters for each run.
The sender restricts mapped versioned transitions to activity.activity.
The receiver checks source and destination and reuses the eventless
standalone apply and verify guards. This does not cover missing-state
repair, generic CHASM, successor artifacts or workflow transition history.
The manual trigger restoration and documentation were not rerun.

## Missing standalone state during Verify on unequal shards

[52607389780](https://github.com/auenkr/temporal-rs/actions/runs/52607389780)
at 416a9ab3a passed the all-Go control and Go to Rust comparison with
both format patches empty. Manual selector `mapped-repair` uses pinned
Go 6f1263af4e13f70502187053004d4680d582e043 as sender in both arms.
The disposable 4/8/2 clusters route the probe from active shard 1 to
standby shard 5 and replica shard 1. Only standby goes through the relay.

| Standby | Run | Initial stream → Verify stream |
| --- | --- | --- |
| Go | 01a2c387-0605-7762-8d25-bfcd6c72df93 | 3 → 5 |
| Rust | 01a2c388-1df7-7323-a1b6-7651c72295d3 | 2 → 3 |

The relay terminated the first stream before sending transition 1.
Go replayed task 1048579 as Verify. Each receiver requested
SyncWorkflowState for the original activity, target cluster 2 and no
base transition. With the real response pending, standby had zero rows
for this run in executions, current_executions and chasm_node_maps.
The source task remained present and its reader cursor was 1048576.
No covering ACK had reached the relay.

After forwarding the snapshot, the relay withheld ACK 1048580.
All five snapshot nodes matched the stored shard 5 node data and update
transitions. Local Describe showed attempt 1 and zero heartbeats.
The source still retained task 1048579 at cursor 1048576 while the
sibling and direct replica reached 1048580. Rust logged
`repaired standalone transition` at count 1. Releasing the relay let the
durable cursor advance to 1048580. Heartbeat task 1048581 then replicated,
all readers passed it and the observed standby cursor reached 1048582.
The initial row disappeared naturally. All three SQL heartbeat nodes
and local Describe results agreed at transition 2 with one heartbeat.

This proves recovered state before ACK release to the sender. The relay
does not measure the exact receiver commit instant relative to its first
outbound ACK. No synthetic rows, direct deletes, generic CHASM enablement
or runtime changes. No inference about Rust-originated Verify, missing
intermediate deltas or crashes during repair. Manual dispatch restoration
and documentation were not rerun.

## Rust-originated Verify for mapped standalone activity

The previous Rust snapshot replay observation is superseded for warm
mapped standalone reads. A History handler now shares sent transition
history across streams, keyed by replication reader and full run key.
The host LRU takes its byte budget and TTL from the replication progress
settings at construction. Unlike Go it does not resize on a live setting
change. A covered transition yields eventless Verify with the original
task ID and reference. A miss uses normal state conversion. The hint
never advances a reader. Equal-shard behavior, forced sends, event-bearing
tasks and successor cases do not use this optimization. Generic CHASM
remains guarded.

### Missing first delivery

[52610253268](https://github.com/auenkr/temporal-rs/actions/runs/52610253268)
at 04d0e5dc8 passed the three handler tests and both live assertions.
The job failed at the final rustfmt gate on a single line wrap. The
runner patch was applied before the covered-state run below. The
[readiness workflow](https://github.com/auenkr/temporal-rs/actions/runs/52610254655)
also passed both lifecycle and both standby checks on 04d0e5dc8.

Manual selector `sender-verify` uses Rust History as source with Go
6f1263af4e13f70502187053004d4680d582e043 or Rust receivers on the same
4/8/2 fixture as the pinned Go source control 52607389780.

| Receiver | Run | Lost Sync → Verify streams |
| --- | --- | --- |
| Go | 27826b7c-9768-49d8-bde0-8ffff9315a8e | 4 → 5 |
| Rust | aa1646aa-400b-47c0-91cf-15adc0e4360d | 2 → 3 |

Both received Verify for task 1048578 after the initial frame was lost.
While the nil-base SyncWorkflowState response was pending, the receiver
had no execution, current pointer or nodes. Its cursor stayed at 1048576
with the task retained. All five snapshot nodes and the local Describe
matched before releasing ACK 1048580. The following heartbeat 1048581
persisted across all three clusters and the slow cursor reached 1048582.
The source removed the initial task naturally. Rust logged repair at
transition 1. These outcomes agree with the Go source control.

### Already committed state

[52612249617](https://github.com/auenkr/temporal-rs/actions/runs/52612249617)
at 69114778d passed with both format patches empty. Manual selector
`sender-covered` disconnects after delivery of heartbeat task 1048587.
Rust replayed Verify on streams 4 → 5 to Go and 2 → 3 to Rust. Rust
logged verification of covered transition 2. The slow cursor remained
1048586 while both other readers reached 1048588. Prefix 1048581 was
removed while the target survived 72.827 s and 72.845 s respectively.
After release both arms reached 1048588 with the row still present.
Removal was observed about 27 s later with exactly one heartbeat.

The focused tests check run, reader, failover version, future transition
and eviction boundaries. The live runs used warm sender processes.
They do not establish restart, live resize or missing intermediate delta
behavior. Manual selector restoration and this note were not rerun.

## Intermediate heartbeat repair and cold sender recovery

[52616441079](https://github.com/auenkr/temporal-rs/actions/runs/52616441079)
passed at 0dc9db5cf on dacc430a2 with pinned Go
6f1263af4e13f70502187053004d4680d582e043. Both format patches were
empty and three Rust replication handler tests passed. Manual selector
`mapped-cold` uses separate disposable PostgreSQL fixtures for Go → Rust
and Rust → Go, with 4 source, 8 standby and 2 replica shards. Only the
standby stream from shard 1 to 5 is faulted.

In both directions the relay disconnected before sending task 1048581.
The standby had the root but no LastHeartbeat. Warm Verify triggered
SyncWorkflowState from version 1, transition 1. Both returned a mutation
containing heartbeat transition 2 while the durable cursor was 1048580.
The relay held covering ACKs through SQL and local Describe checks on
all three clusters, then observed cursor 1048582.

The relay withheld task 1048583 before delivery. With sender History
offline the task bytes and cursor 1048582 were unchanged, both other
readers had passed the task and standby still held transition 2.
Before stopping, Go had prepared a delta from 2 and Rust a snapshot.
Rust chooses a mutation base from earlier Sync frames on the same stream
in handler/replication.rs. Verify and the separate repair RPC do not
populate that stream's activity_bases. This can increase payload size.

New sender processes on the same databases reacquired range 2 from 1.
Both replayed 1048583 as a full snapshot on new streams. All three
clusters agreed on heartbeat count 2, payload and recorded time before
ACK release. The slow cursor reached 2097152. Follow-up task 2097153
used base 3 in both arms, all readers passed it and both withheld tasks
disappeared naturally. Final heartbeat count was 3 at transition 4.

This covers a controlled sender stop and restart with the receiver
running. Abrupt power loss, live resizing and other CHASM archetypes
remain untested here. No runtime or guard changes. The branch-only push
trigger was removed after the run. Documentation and manual dispatch
restoration were not rerun.

## Reusing a mapped activity mutation base after Verify

The extra snapshot in 52616441079 came from sender conversion. Pinned Go
6f1263af4e13f70502187053004d4680d582e043 reads progress by run and target
cluster in service/history/replication/raw_task_converter.go. The Verify
path returns early. A later Sync can use LastSyncedTransition from
progress_cache.go even though no Sync frame preceded it on the new stream.
Rust retained enough host progress to emit Verify but only searched
the current stream for mutation bases.

For tracked eventless mapped standalone activities, Rust now falls back
to the last sent transition for the same reader and workflow key when
the stream has no earlier base. Sent progress is never an ACK. The
existing first-sync, force, increasing-count, transition history,
breakpoint and tombstone checks still gate mutation generation. A
cold sender without progress sends a snapshot. Generic CHASM remains
guarded. No persistence or cursor logic changed.

[52618742123](https://github.com/auenkr/temporal-rs/actions/runs/52618742123)
passed at 967b4f80a. In each arm the relay measured proto.Size of
ReplicationTask 1048583 at transition 3 twice, before delivery as a
delta from 2 and after cold sender restart as a snapshot. Go measured
1167 and 1324 bytes. Rust measured 603 and 1147 bytes, a reduction of
544 bytes (47%) for this task. These are uncompressed protobuf sizes
from the same run within each arm. They do not measure throughput,
CPU, compressed traffic or the size of the historical baseline frame.
Both arms recovered and cleaned up with cursor 2097154.

[52621109029](https://github.com/auenkr/temporal-rs/actions/runs/52621109029)
passed at c5e06c665. Manual selector `mapped-delta` delivers the same
post-repair transition instead of withholding it for `mapped-cold`.
Go → Rust (1175 bytes) and Rust → Go (600 bytes) applied the delta
from 2 while ACK 1048584 was held. SQL and local Describe agreed on
the heartbeat payload, timestamp and count across all three clusters.
Both reached cursor 1048586 after the follow-up and observed natural
cleanup. No state or ACK divergence was observed. Both runs had empty
format patches. Manual trigger restoration and documentation were
not rerun.

## Lost delta and repeated Verify on a warm sender

[52623539282](https://github.com/auenkr/temporal-rs/actions/runs/52623539282)
passed at 11cb7a25b on faf6a0d5b with pinned Go
6f1263af4e13f70502187053004d4680d582e043. Manual selector `mapped-loss`
first repaired transition 2 from 1. The relay dropped the next delta
before standby apply and disconnected again after receiving its first
Verify, before forwarding it. Go → Rust used streams 3, 4 and 5 for
task 1048583. Rust → Go used 5, 6 and 7 for that same task ID.

Both warm senders remembered transition 3 while the standby still
stored heartbeat transition 2. The second Verify caused a real
SyncWorkflowState request from 2. Both returned a mutation. The source
still held task 1048583 with durable reader cursor 1048582 and no
covering ACK at repair. SQL and local Describe agreed across all three
clusters before ACK release. Cursor 1048584 followed, then task 1048585
used base 3. Both reached 1048586 and naturally removed the two
faulted tasks with three heartbeats at transition 4.

This exercises repair with a valid older base and warm sender progress.
It does not force a history breakpoint, cache expiry or a failed repair
RPC. Cold snapshot fallback remains covered by 52618742123. No runtime
or generic CHASM changes. Both format patches were empty. Documentation
and manual trigger restoration were not rerun.

## Transient repair RPC failure after delta loss

[52625771459](https://github.com/auenkr/temporal-rs/actions/runs/52625771459)
passed at 583a19343 on 8c86b8250 with pinned Go
6f1263af4e13f70502187053004d4680d582e043. Manual selector `mapped-retry`
extends `mapped-loss`. After dropping the delta and first Verify, the
relay obtained a valid SyncWorkflowState reply from transition 2 and
returned gRPC Unavailable once instead of forwarding that reply.
The receiver initiated the next request without fixture retries.

Go → Rust replayed Verify on stream 6 after failure on stream 5.
Rust → Go retried the RPC without another observed Verify and used
stream 7 for the follow-up. Both attempts in each arm saw identical
source task 1048583 bytes, range 1, durable reader cursor 1048582,
no covering ACK and standby heartbeat transition 2. Both successful
replies contained mutations from 2. SQL and local Describe agreed
across three clusters before ACK release. The cursor reached 1048584,
then 1048586 after a mutation from 3. Both faulted tasks disappeared
naturally and the final heartbeat count was three.

The Rust receiver used an extra stream in this trace. No state loss
or premature acknowledgement was observed. This tests one transient
response loss, not sustained outages or retry exhaustion. No runtime
or generic CHASM guard changes. Format patches were empty. The final
manual trigger restoration and documentation were not rerun.

## Bounded repair outage after mapped delta loss

Manual selector `mapped-outage` drops valid transition 3 repair replies
for 30 seconds with Unavailable. Only receiver requests drive retries.
The original 90-second recovery deadline and service defaults remain.

[52627535906](https://github.com/auenkr/temporal-rs/actions/runs/52627535906)
at 53f0bb45d failed overall. Go → Rust passed with 15 rejected replies
on streams 5 through 19, roughly two seconds apart. Stream 20 obtained
the mutation at 30.040 s. Cursor 1048582, range 1 and task 1048583
bytes stayed fixed. The follow-up reached 1048586 and cleanup passed.
Rust propagates repair failure out of consume. The stream supervisor
in temporal-server/src/services/history/replication.rs removes finished
handles after scanning and sleeps one second between scans. It has
no per-task attempt limit in that loop.

Rust → Go exposed a mistaken fixture assertion. It required the cursor
to stay fixed even when Go reported the first pending task. Pinned Go
6f1263af4e13f70502187053004d4680d582e043 returns the queue front in
ExecutableTaskTrackerImpl.LowWatermark. Rust persists that inclusive
minimum and reports the last acknowledged ID as minimum minus one.
The corrected check permits movement to the pending ID only when
the relay observed that exact watermark. It rejects regressions,
covering ACKs before repair, missing or changed task bytes and shard
range changes.

[52630202730](https://github.com/auenkr/temporal-rs/actions/runs/52630202730)
at 865448e0b reran only Rust → Go and passed. Go remained on stream 7
through 12 failures and recovered at 31.911 s. The relay observed
1048583 after attempt 1. SQL first showed that pending minimum at
attempt 4 and still retained identical task bytes in range 1 through
repair. The cursor reached 1048584 after release and 1048586 after
the next heartbeat. Both directions matched SQL and local Describe
before releasing the covering ACK and naturally removed both tasks.

Go's ExecutableTaskImpl.RetryPolicy uses the defaults in
common/dynamicconfig/constants.go of 1 s initial delay, 1.2 multiplier,
5 s maximum interval, 80 attempts and 10 minutes expiration. The
observed RPC counts do not establish exhaustion of that task policy.
Rust opened more streams in this bounded comparison. Neither arm
lost state or acknowledged the pending task early. No runtime or
generic CHASM guard changes. Both format patches were empty. The
manual-only two-direction selector and documentation were not rerun.

## Mapped Verify exhaustion at the pinned retry limit

Manual selector `mapped-exhaust` rejects exactly 80 real repair
responses following loss of transition 3 and the initial Verify.
It then permits all requests. The source task must remain intact
throughout the failures. Each arm gets separate disposable PostgreSQL
databases. No retry settings, service deadlines or DLQ data are edited.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 uses 80 total
attempts (common/backoff/retrypolicy.go), 10 minutes expiration,
1 s initial delay, multiplier 1.2 and 5 s maximum interval. The
executable task tracker calls MarkPoisonPill on NACK before advancing
its low watermark. DLQ v2 defaults on. ReplicationDLQMaxRetryAttempts
defaults to zero, meaning unlimited retries for a failed DLQ write.
That setting is independent of the repair retry budget.

[52633956170](https://github.com/auenkr/temporal-rs/actions/runs/52633956170)
at 689c0fd0e failed. Retained observations follow.

* Go → Rust exhausted the injected failures in 158.192 s. Rust kept
  reconnecting and repaired on stream 85 at 160.189 s. No DLQ row
  appeared. The next heartbeat replicated and cleanup reached 1048586.
  Rust receiver retry and DLQ parity remains unresolved.
* Rust → Go NACKed at 340.353 s. Verify had no RawTaskInfo. Pinned Go
  logged a caught panic in ExecutableTaskImpl.MarkPoisonPill at
  executable_task.go:969. The stream restarted and repaired at 341.964 s
  with no DLQ entry. Final convergence did not establish DLQ parity.
* Go → Go NACKed at 339.328 s and recorded task 1048583 in the v2
  replication DLQ, source shard 1, standby shard 5. The first probe
  withheld ACK 1048584 for a further 30 s. Another Verify arrived
  during the hold and the probe failed its no-prior-ACK assertion.
  The follow-up releases the ACK upon matching durable DLQ evidence
  and observes the standby after release.

[52638813831](https://github.com/auenkr/temporal-rs/actions/runs/52638813831)
at cc4c5a3b4 passed the isolated Go control. Attempt 80 failed at
340.885 s on stream 5. The standby logged NACK then DLQ enqueue 16 ms
later. The decoded v2 row matched the original task, run, activity,
namespace, transition and source shard. The legacy DLQ was empty.
While covering ACK 1048584 was held the source retained task 1048583
at inclusive cursor 1048583. After release the cursor passed the task
and natural cleanup removed it. The DLQ row remained and the standby
heartbeat stayed at transition 2 for at least 30 s. Resuming RPCs
alone did not redrive the task. No DLQ merge or deletion was requested.

### Rust sender metadata fix

[52639048249](https://github.com/auenkr/temporal-rs/actions/runs/52639048249)
at bebd18c18 passed Rust → Go exhaustion and normal post-repair delivery.
Pinned Go raw_task_converter.go attaches the serialized source task
after conversion. Rust now uses tasks::serialization::to_replication
on the original task when emitting a mapped standalone Verify. It
does not synthesize a task from the verification attributes.

The relay compared decoded source SQL and Verify metadata with
proto.Equal for transitions 2 and 3. Go NACKed task 1048583 after
80 failures in 345.144 s on stream 7 and logged DLQ enqueue 720 ms
later. No captured panic appeared. With ACK 1048584 held and the
source cursor still 1048583, the decoded DLQ payload equaled the
Verify metadata. After ACK release the source task disappeared,
the matching DLQ entry remained and the standby was still at 2
after at least 30 s, matching the isolated Go control.

The separate normal arm verified transition 2, delivered a 600-byte
transition 3 mutation before ACK release, reached cursor 1048586
and cleaned up. The format patches were empty. Rust receiver retry
and DLQ policy remains open. Generic CHASM handling is unchanged.
The final manual workflow and notes were not rerun together.

## Receiver retry budget and failed DLQ writes

The mapped, single-lane standalone Verify path now distinguishes
Unavailable from SyncWorkflowState from local validation, lease and
persistence errors. Only that remote failure enters the configured
exponential retry loop. Each attempt verifies state again and releases
the run lease before RPC. A pending watermark keeps the first required
task inclusive. At exhaustion, the receiver validates source identity,
task type, transition and eventless shape before sending the original
task to the host's v2 DLQ writer. Write failures retry the write itself.
The receiver sends a covering ACK only after a successful write.

The default DLQ write budget is unlimited. If a positive operator
limit is reached, this path stops the stream without ACK rather than
implementing Go's optional discard behavior. Legacy DLQ, other RPC
codes, tiered streams and other CHASM archetypes are outside this
change. The attempt count is per delivery and does not survive a
receiver restart.

[52643482407](https://github.com/auenkr/temporal-rs/actions/runs/52643482407)
at 8f713000e failed overall. All six focused Rust tests passed.
Go → Rust reached attempt 80 on stream 5 in 341.751 s. A disposable
standby trigger rejected two v2 inserts. Its nontransactional sequence
confirmed both failures while the original task bytes remained intact,
the inclusive cursor was 1048583 and no covering ACK had arrived.
After trigger removal the committed v2 payload matched the source and
Verify. ACK 1048584 was released and natural cleanup retained the DLQ
row. The independent recovery arm repaired on stream 5 after 12
failures in 33.368 s, delivered the next heartbeat and cleaned up.
[History readiness](https://github.com/auenkr/temporal-rs/actions/runs/52643482454)
passed all four active jobs.

The Go control received a transport GOAWAY with debug data
`max_age` after attempt 79. The new Verify on stream 7 had a fresh
retry budget. It recovered when the relay released the outage after
80 total errors, so this arm could not establish DLQ disposition.
The probe now rejects stream replacement during exhaustion. Only
disposable exhaustion fixtures set frontend.keepAliveMaxConnectionAge
to 12 minutes to isolate the retry budget from the default 5-minute
connection age plus 70-second grace. Retry settings remain unchanged.
The runner's Rust formatting patch was applied in the follow-up.

[52651397502](https://github.com/auenkr/temporal-rs/actions/runs/52651397502)
at f6090de5e passed all six focused Rust tests with empty format
patches. The Go control reached 80 failures in 337.771 s on stream 5.
Two rejected DLQ writes left source task 1048583 intact at inclusive
cursor 1048583 with no covering ACK. Go logged two failed enqueues
one second apart and a successful enqueue the following second.
Rust without a DLQ fault exhausted at 340.237 s on stream 5. In both
arms the decoded v2 entry equaled the original persisted task and
Verify metadata. The relay checked the entry on receipt of covering
ACK 1048584 and before forwarding it. Natural source cleanup left
one matching DLQ row, no legacy row and the standby at transition 2.

Use `mapped-dlq` for the two rejected-write cases and Rust recovery,
or `mapped-exhaust` for exhaustion without a write fault. The tests
used pinned Go 6f1263af4e13f70502187053004d4680d582e043. No DLQ
redrive, ambiguous commit or process restart during a write was tested.
The manual-only selector restoration and notes were not rerun.

## Stock Frontend connection age during mapped repair

[52655058576](https://github.com/auenkr/temporal-rs/actions/runs/52655058576)
passed at 020c6e2a6 on 00c6b9c28 with pinned Go
6f1263af4e13f70502187053004d4680d582e043. Manual selector
`mapped-rollover` ages the existing connection for 55 seconds before
starting the activity. It skips the 12-minute fixture override and
keeps stock Frontend max age (5 minutes plus 70 seconds grace).
The relay requires a max_age GOAWAY on the affected stream between
55 and 79 rejected repairs. It releases after 80 errors across streams.

* Go → Rust saw GOAWAY after 63 failures. Verify for task 1048583
  moved from stream 5 to 7. The interval between the first two failures
  on stream 7 was 1.028 s, down from 4.276 s before rollover. Repair
  succeeded after 17 further failures at 322.403 s.
* Go → Go saw GOAWAY after 76 failures. The same task moved from
  stream 5 to 6. The interval fell from 4.476 s to 1.026 s. Repair
  succeeded after four further failures at 333.237 s.

Both receivers restarted backoff and accepted the next repair after
80 aggregate failures. Neither delivery individually exhausted the
80-attempt budget. In both arms the original task bytes and range 1
remained intact at inclusive cursor 1048583 through repair. The relay
validated Verify metadata against SQL, held the covering ACK through
three-cluster SQL and Describe convergence, then observed 1048584.
The next heartbeat reached 1048586. Both faulted tasks disappeared
naturally and both legacy and v2 DLQs were empty at final inspection.

All six focused Rust tests passed and both format patches were empty.
Connection age jitter can move rollover outside the asserted window.
This run covers one rollover per arm. It does not establish a global
retry cap across repeated reconnects. No runtime changes. Manual-only
workflow restoration and documentation were not rerun.

## Two stock connection rollovers during one repair outage

[52658628080](https://github.com/auenkr/temporal-rs/actions/runs/52658628080)
passed at a62005796 on 626adeb17 with Go
6f1263af4e13f70502187053004d4680d582e043. Manual selector
`mapped-repeat` keeps stock Frontend connection age and retry policy.
Only this case uses a 13-minute observation bound, a 16-minute eager
activity timeout, an 18-minute per-arm limit and a 50-minute job.
The relay requires two actual max_age GOAWAYs after 55–79 rejected
repairs per delivery, then rejects three more replies before release.
It checks the first retry interval on each replacement stream.

* Go → Rust used streams 5, 6 and 9. The three deliveries saw 73, 68
  and 3 failures. Backoff restarted at 0.906 s and 1.049 s. Repair
  succeeded after 144 failures in 605.493 s.
* Go → Go used streams 7, 8 and 10. The deliveries saw 76, 75 and 3
  failures. Backoff restarted at 1.023 s and 0.933 s. Repair succeeded
  after 154 failures in 649.548 s.

Both arms exceeded 80 aggregate attempts and 10 minutes across
deliveries. No single delivery exhausted its budget. The original
task bytes and range 1 survived both rollovers. The inclusive cursor
remained at or below task 1048583 until repair. All three clusters
agreed on the heartbeat before ACK release. Cursors passed 1048583
and reached 1048586 after the follow-up. Both faulted tasks disappeared
naturally. Legacy and v2 DLQs were empty at final inspection.

All six focused Rust tests passed with empty format patches. Stock
connection age jitter can move a rollover outside the required window.
This does not bound recovery during indefinite disconnection. No
runtime changes. Manual-only restoration and notes were not rerun.
