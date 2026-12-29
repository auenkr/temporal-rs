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
