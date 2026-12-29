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
