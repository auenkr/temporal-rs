# Live HistoryV2 signals after a competing reset

Run `namespace-smoke.yml` with `global_restore=true` and `divergent_reset=true`.
Use separate branch refs for concurrent dispatches. The workflow cancels an
older run on the same non-main ref. The `sender` label identifies Rust on
cluster A (the new active receiver of reverse traffic), `receiver` puts Rust
on B (the former active sender), `sender-rust` uses Rust on both, and `go`
is the pinned all-Go control.

Both clusters have workflow task completion event 4 at version 2. Hold B's
signal and task schedule (events 5–6) and next signal (7) in the reverse
relay. Return ownership to A at version 11 and reset at completion 4 before
release. A terminates the old run and forks after event 3. The winning prefix
is the three shared events, reset failure, and task schedule. Require the
current run ID, identical prefix, both original signal attributes in order at
6 and 7 with version 11, and protobuf-equal decoded history after replay.
The relay withholds acknowledgments after commit, forces a replacement stream
with or without restarting A's History, then checks both the wire watermark
and persistent reader past an independent marker termination on shard 1.

## Baseline

Fixture 83ecb9af on b823593b runtime, Actions 51837696410. Both Go controls
passed. Cold job 160260975583 held tasks 1048605 and 1048608. At 19:49:01 UTC
on 2026-12-25 the relay withheld 1048609 with persisted and wire cursors at
1048601. Stream 3 replaced stream 2. At 19:49:04 both cursors reached 1048631,
past marker 1048614. Seven events and exactly two signals survived restart.
Cold Rust source with Go winner passed. The remaining warm Rust source with
Go winner was canceled by a newer dispatch. All four Rust winner jobs failed.
Job 160260975949 stopped before acknowledgment with `former-owner branch conflict`.

Initial repair 4082b3e0 reached a debug stack overflow on the active History
worker (51842693141, artifact 17871331876). The eventual frontend host error
masked this. Inspect active-history-rust.log first. Isolate the nested commit
instead of increasing runtime stack sizes.

## Repair and limits

M6 repeated the comparison on b925725a runtime (51843199353, 2b2ae121).
All four Go winners passed and all four Rust winners hit the same guard.
The gap predates the mixed-stream changes. Both warm and cold Rust-source
controls with a Go winner passed on the follow-up 51842693141.

Boxing just the handler and winner persistence (71789741) still overflowed.
A scoped task for the two writes (0f0e9769) reached the exact seven-event
commit but overflowed after replaying the first task. 6df7d39d also boxes
stream delivery and ordinary passive persistence. The stream awaits completion
before advancing. The transport and server endpoints are unchanged.

The exception requires live replication, validated origin and namespace
ownership, one former epoch, and a terminated base with a direct reset link.
Recheck the current pointer under ordered run locks. The fork follows a
completed task. Accept a signal and schedule, then single signals with request
IDs. Require the active reset to have a pending unstarted task and the matching
fork. Other shapes, unrelated branches, buffered state and transition histories
remain guarded. This does not implement general conflict resolution.

Write the winner first, then store the losing batch on a noncurrent branch of
the terminated base. These are separate writes. A retry between them checks
request ID, attributes and links on the winner. If the winner advances to an
unsupported shape, stop before acknowledgment. Replay after both writes
requires an exact stored batch. The test forces interruption after both writes,
not between them. It checks the winning cluster and reverse stream progress,
not convergence of every branch on the former owner.

Actions 51848838476 passed 8/8 on 6df7d39d3422955dbf68fb5a07ddb4eb71a316cb.
The four Rust-winner logs (17873690818, 17872534659, 17872433717, 17871959844)
all recorded rejection before acknowledgment for a forged local version and
an unrelated prefix. Cold Rust/Rust job 160296652223 rejected on streams 2
and 3, then committed tasks 1048605 and 1048608 on stream 4 at 21:18:29 UTC.
The held ack was 1048606, durable cursor 1048597 and wire cursor 1048601.
Replacement History PID 7744 replayed on stream 5. At 21:18:36 both cursors
were 1048615 past marker 1048613. The winning history remained exactly seven
events with the two signals once each.
