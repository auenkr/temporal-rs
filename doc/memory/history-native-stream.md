# Native History replication stream — 2026-12-27

Branch `t3/codex-history-native-stream` from `6e67eeae6`; tested
`acb1dd51b6480657dcbabb0fc22135d54f7c37b4`. Actions `52045755045`,
`namespace-smoke.yml global_restore=true history_case=native_stream`, built
the repository Go server and compared all-Go with only active History Rust.
The global restore setup uses two disposable PostgreSQL clusters, transition
history off, immediate shard writes and single-task batches. No gap relay,
manual ReplicateEventsV2, polling delivery or synthetic acknowledgement.

After the native standby established its reader, the harness stopped the
standby processes and started a shard-1 workflow. It opened HistoryService
StreamWorkflowReplicationMessages directly on verified peer 127.0.0.1:7234
with client cluster 2, server cluster 1, both shard 1. It cancelled without
acknowledging, closed the active shard, then opened another stream. Both
jobs returned the same protobuf task before and after reacquisition within
each job. PostgreSQL reader 8589934593 stayed at 1048576 across epoch 1→2.

| Job | Unacknowledged task replayed | Native persisted next after restart |
| --- | ---: | ---: |
| 160924826753 native-go | 1048582 | 2097152 |
| 160924827160 native-sender (Rust History PID 13499) | 1048581 | 2097152 |

Restarting the Go standby on its existing databases delivered both events
through the native stream. With redirection disabled, active and standby
histories were protobuf-equal. The final reader position is an exclusive
watermark, not necessarily task ID + 1 after a shard range change. This
checks a durable initial acknowledgement across reacquisition and a new
persisted acknowledgement after delivery, not a second crash after delivery.
Single-lane HistoryV2 only; no SyncActivity, tiered lanes or default write
throttling claim. No production changes were needed for this case.

## Go active, default checkpoint timing, two standby restarts

Branch `t3/codex-history-native-standby`, tested
`7c6ed8e2714d3a9945284ab84969f06211f5d44e` with pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Actions `52046874807`
passed on the first dispatch of `namespace-smoke.yml global_restore=true
history_case=native_standby`. No shard update interval overrides (Go defaults:
10 seconds first update, five minutes minimum thereafter). Transition history
was off. Only standby History changed; its Rust PIDs were 13062, 13740, 17803.

Both jobs stopped standby after its initial durable acknowledgement. While
offline, a direct 7234 reader cancelled without acknowledging task 1048582
and received the same task after shard reacquisition (epoch 1→2, persisted
next still 1048576). The first standby restart consumed that backlog natively.
From the post-start history check to observing next=2097152 in PostgreSQL:
4m42.948s all-Go (160928465602), 4m46.200s Rust standby (160928465385).
These are persistence observations, not wire acknowledgement latency.

After that durable acknowledgement both jobs stopped standby, closed the
active shard again and restarted standby. Epoch 3 retained next=2097152
and the same two-event history. A new termination produced exactly three
matching events with redirection disabled. No relay or manual application.
This is graceful restart around a pending task, not a receiver crash between
applying a task and sending its acknowledgement. No SyncActivity coverage.

## Same-revision stream evidence, separate from unary coverage

`history-native-stream-evidence.yml` on `t3/history-native-stream-evidence`,
revision `7dd7fc3ffec38d3587bbb6afcfb78bda771610d9`, Go pin
`6f1263af4e13f70502187053004d4680d582e043`, passed Actions `52172433551`
attempt 1. Pair job `161334458035` produced `history-stream-evidence`
artifact `18001501525`. The two `native_stream` jobs reused the existing
unproxied PostgreSQL fixture with fast shard writes, not the default timing
`native_standby` test. No production or unary checker change.

| Active → standby | Job | Active PID / listener inode | Task | Exclusive bound on both reads |
| --- | --- | --- | --- | --- |
| Go → Go | 161330452205 | 23933 / 51622 | 1048582 | 1048583 |
| Rust → Go | 161330452576 | 25100 / 55178 | 1048581 | 1048582 |

The direct `StreamWorkflowReplicationMessages` peer was `127.0.0.1:7234`.
The active binary, service arguments and listening socket matched before
the first read and after native delivery. With standby stopped, cancellation
without acknowledgement and shard reacquisition advanced epoch 1 → 2 but
left reader `8589934593` at next `1048576`. The same task replayed in each
lane. After native Go standby restart (verified listener on 8234), both
local histories matched exactly at two events with redirection disabled,
and the persisted active reader advanced to `2097152` in epoch 2. The
artifact pairs deterministic task and history digests **within** each lane;
independent runs have different IDs. This proves durable acknowledgement,
not wire ACK timing or Rust receiver behavior. Do not add this bidirectional
method to unary counts or pool results across revisions.

### M2 integration

The standalone manual workflow uses the same native-stream-evidence fixture and pairing script as the [supplemental audit](https://github.com/auenkr/temporal-rs/actions/runs/52352616911). That run at da22940b6 retained Go and Rust sender artifacts 18073284365 and 18075675892. M2 gates capture with STREAM_PROOF so unrelated native stream cases keep their existing behavior. The standalone wrapper was added separately without repeating the producer runs. The evidence remains separate from unary inventory counts.

## Rust receiver pair and cold readback

`t3/history-native-stream-receiver` extends `6f4032e79`. Actions `52174056913`
attempt 1 passed at `e0105800e43ed72e839122b6087fa9bd33ab42b3` with the
same Go pin. Pair job `161339702134`, `history-stream-evidence` artifact
`18001094015`. Dispatch `history-native-stream-evidence.yml` with
`receiver=rust` to select only the two Rust receiver lanes. Unlike the
older default-interval Go → Rust check, this also compares Rust → Rust
with the same fast shard writes, live listener attribution and digest checks.

| Source | Job | Task / exclusive bound | Rust receiver PID before → after cold restart |
| --- | --- | --- | --- |
| Go | 161335710751 | 1048582 / 1048583 | 25216 → 25858 |
| Rust | 161335710453 | 1048581 / 1048582 | 23640 → 24294 |

Both direct reads replayed the identical task after source reacquisition
(epoch 1 → 2, PostgreSQL reader `8589934593` unchanged at `1048576`).
Native Rust consumption matched both local events with redirection disabled
and advanced the durable next cursor to `2097152`. After stopping standby,
closing the source shard and starting a new Rust listener on 8234, the same
two events were readable at epoch 3 with next `3145728`. A fresh termination
then produced exactly three matching events. No runtime fix was needed.
This is graceful restart after durable acknowledgement, not a crash during
apply or a measurement of wire timing. The earlier Go receiver pair remains
separate evidence at its own revision; no unary coverage change.

M2 retains opt-in proof capture and artifact upload for both dedicated
fixtures. Only the Rust receiver fixture selects native-receiver and
native-history. Keep the fast non-capture return in the else branch so
Rust proof runs reach the cold restart. The integrated workflow defaults
to Go and uses manual dispatch. The run above measured the source branch.

## Paired SIGKILL during application and after commit

Recovered the isolated `9fa7e9731` fixture (prior Actions `52049204643`,
not on this base) rather than adding another crash protocol. The new run
adds live History listener attribution, a digest of the replicated History
attributes on every delivery, an exact two-event read before termination
and a paired artifact covering both cuts. No production or unary edits.

`t3/history-native-crash-evidence` from `629cd3ccb`, tested
`d3ed7f5cb55b518dc496655d56c469fbffd7cca7`, pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. `history-native-crash-evidence.yml`
run `52175836913` attempt 1 passed. Pair job `161344079461`, artifact
`history-native-crash-evidence` `18002274256`.

| Go source → receiver | Job | Task | Receiver PIDs: insert / after commit / recovered |
| --- | --- | --- | --- |
| Go | 161341523162 | 1048580 | 23080 / 23205 / 23283 |
| Rust | 161341523348 | 1048582 | 23286 / 23403 / 23435 |

1. A disposable PostgreSQL AFTER INSERT trigger held the standby execution
   transaction. Once its advisory lock was visible, SIGKILL stopped only
   standby History. The harness terminated the paused backend and removed
   the trigger. No execution was visible; source next stayed `1048576`.
2. On replay the source Go Frontend build overlay observed and withheld
   acknowledgement `1048584` before forwarding to source History. Another
   SIGKILL left one committed execution at next_event_id 3, source next still
   `1048576`. This is lost acknowledgement **after send**, not a pre-send cut.
3. After releasing the gate, the third listener received the same run, task
   and History attributes. Both source SQL cursors advanced to `1048584`.
   With redirection disabled, local histories matched exactly at two events,
   then three after termination, with one execution at next_event_id 4.

Scope: single-task batches, immediate shard writes, HistoryV2 on disposable
PostgreSQL. No synthetic ack, manual replay, source crash or DLQ coverage.

## Replace the crashed receiver with the other implementation

The previous cuts restarted the same binary. `t3/history-native-crash-swap`
from `df2ca2fef` changes only standby History after each SIGKILL. Dispatch
`history-native-crash-evidence.yml` with `replacement=swap` (`same` retains
the control). Actions `52176975900` attempt 1 passed at
`f67cefbdeb18108f70e0c253215b872b0931116a`, same pinned Go source and
Frontend overlay. Pair job `161348608201`, artifact `18003826537`.

| Receiver order: blocked insert → committed but ACK withheld → recovered | Job | Verified History listener PIDs |
| --- | --- | --- |
| Go → Rust → Go | 161345211759 | 23015 → 23138 → 23194 |
| Rust → Go → Rust | 161345211557 | 24802 → 24920 → 24995 |

In each lane all three deliveries carried task `1048582` with matching run
and History attributes. The standby SQL row was absent after the first kill
and had next_event_id 3 after the second. Source next stayed `1048576` at
both cuts, then advanced to `1048584` after the final replacement. Exact
two-event histories before termination and three afterward, with one row
at next_event_id 4, ruled out duplicate application in these runs. The
second cut still withholds an already sent ACK at the source Frontend.

## Source replacement after receiver commit, before source acknowledgement

`t3/history-native-source-swap` from `9cc6007c8`, tested
`224ef9b99e9169e083216af67ec29632619e2277`, pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Actions
`history-native-source-swap.yml` run `52178632885` attempt 1 passed all
three lanes and comparison job `161354063959`, artifact `18003008611`.
The prior receiver tests kept source History unchanged; this fixture keeps
the Go receiver listener and both Frontends alive and replaces only source
History. No trigger or receiver kill in this mode.

| Source History | Job | Task | 7234 listener PIDs |
| --- | --- | --- | --- |
| Go → Go | 161350520486 | 1048582 | 23690 → 23889 |
| Go → Rust | 161350520209 | 1048580 | 23332 → 23538 |
| Rust → Go | 161350520464 | 1048581 | 23221 → 23442 |

In each lane the source Frontend overlay withheld the Go receiver's ACK
`1048584` after SQL showed one execution at next_event_id 3. Source History
stopped gracefully. Its replacement reacquired shard 1 (epoch 1 → 2) and
replayed the same task ID, run and deterministic History attributes digest.
With the new ACK `2097152` still withheld, the same single row remained
and the persisted source reader was still `1048576` on both observations.
After release it reached `2097152`. Local histories with redirection off
matched exactly at two events and again at three after termination, with
one execution at next_event_id 4. This checks History payload identity,
not identical stream watermarks, abrupt source death or Rust receivers.

## Source SIGKILL with a live Rust receiver

`t3/history-native-source-loss` from `54eb03803`, tested
`6f8373f63ef767a682ca9d002f7d305e9b8d84c2` with the same pinned Go.
Dispatch `history-native-source-swap.yml` with `scenario=abrupt`; the
`graceful` option keeps the Go receiver comparison above. Actions
`52180069767` attempt 1 passed all three jobs and verifier `161358765415`,
artifact `history-native-source-swap` `18004741430`.

| Source | Job | Task | Killed → replacement PID | Live Rust receiver PID |
| --- | --- | --- | --- | --- |
| Go → Go | 161355138706 | 1048579 | 25192 → 25369 | 25276 |
| Go → Rust | 161355139102 | 1048582 | 23148 → 23340 | 23231 |
| Rust → Go | 161355139030 | 1048581 | 23070 → 23266 | 23155 |

The receiver had committed one execution at next_event_id 3 and sent ACK
`1048584`, withheld by the source Frontend. The harness verified SIGKILL
of the source listener and read PostgreSQL before launching its replacement.
In every job next was `1048576` before death, while offline and after replay
in epoch 2. The same Rust listener PID and socket inode persisted throughout.
The replay matched the original run, task ID and deterministic History
attributes digest. After ACK release next reached `2097152`. Exactly two
events matched before termination and three afterward with one SQL row at
next_event_id 4. This isolates source History loss, not node or database
failure. No production change or unary coverage adjustment was required.

## Source SIGKILL with a live Go receiver

`t3/history-native-source-loss-go` from `f66ed14be` separates receiver
selection from the source kill. Use `history-native-source-swap.yml`
`scenario=abrupt-go`; `abrupt` still selects Rust and `graceful` remains
the original Go receiver case. Actions `52181521435` attempt 1 passed at
`821f5c2407f7a2bc9b8737f884213830f9e979f9`, Go pin
`6f1263af4e13f70502187053004d4680d582e043`. Comparison job `161362840370`,
artifact `history-native-source-swap` `18004188174`.

| Source | Job | Task | Killed → replacement PID | Unchanged Go receiver PID / inode |
| --- | --- | --- | --- | --- |
| Go → Go | 161359903273 | 1048582 | 23741 → 23943 | 23826 / 54339 |
| Go → Rust | 161359903627 | 1048582 | 22677 → 22866 | 22755 / 47589 |
| Rust → Go | 161359903632 | 1048581 | 23157 → 23350 | 23239 / 50823 |

All three jobs withheld ACK `1048584` after receiver commit. PostgreSQL
next stayed `1048576` before SIGKILL, while source History was down and
after epoch 1 → 2 replay with ACK `2097152` withheld. Each replacement
replayed the same task ID, run and deterministic History attributes digest.
Only after release did next reach `2097152`. Local histories matched at
two events before termination and three after, with one execution at
next_event_id 4. Only source History died; no receiver or database restart.
