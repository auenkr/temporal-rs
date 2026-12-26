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

## Interruption between writes

Actions 51858553110 on 1be1f657 used a PostgreSQL trigger on the exact base
execution, then killed active History while that transaction was blocked.
The order below identifies the winning History process before and after the
cut. Each pair used Go and Rust former owners respectively.

| Winner restart | Go former owner | Rust former owner | Result |
| --- | --- | --- | --- |
| Rust → Rust | 160327878392 | 160327878785 | Exact events 6 and 7 |
| Go → Rust | 160327878653 | 160327878658 | Exact events 6 and 7 |
| Rust → Go | 160327878601 | 160327878598 | Duplicate first signal at 7, second at 8 |
| Go → Go | 160327878537 | 160327878614 | Duplicate first signal at 7, second at 8 |

In job 160327878598 the duplicate shared request ID
`0d2e5e11-81c2-48f7-b7a9-3574740991dc`. Both cursors reached 1048615 past
marker 1048613. Cursor progress alone would miss this integrity failure.
Actions 51859915351 on eb3facf1 inspected the stopped database before restart.
At 22:53:48 UTC job 160332249690 (Go writer) and 22:54:39 job 160332249901
(Rust writer) both found one winning signal, zero base signals, the correct
reset pointer, one branch per run and zero rows in `signals_requested_sets`
for either run. The durable winner already contained event 6. Unpublished
history nodes are distinct from published version histories.

Pinned Go's `ndc/workflow_resetter.go` checks source run/event/version via
`IsResourceDuplicated`. `workflow/mutable_state_impl.go` initializes the
`appliedEvents` map empty on reload. Signal request sets do not participate
in that check. Reversing the two writes risks skipping an uncommitted signal.

## Atomic SQL follow-up

The dedicated publication path requires an existing running reset winner,
its completed base, one batch each, and both record versions. The normal
conflict modes retain their validators. The shard allocates and tracks both
task sets together. SQL fences the range, locks and checks the winner pointer,
updates the winner and its tasks, writes both history nodes, then checks and
updates the base in one transaction. Fork allocation can leave unused branch
metadata on rollback. Neither execution references it. A Go-origin partial
commit still needs exact history matching before publishing only the base.
Non-SQL stores fail closed. Unmodified Go → Go remains a separate failing
control under `reset_cut`. `reset_atomic` selects the six cases involving a
Rust winner before or after the cut, retaining strict final history checks.

## Verification on 5cba9a7f901d4c97c0433f6d1d4f4c7e19715d53

PostgreSQL live cut 51860920536 passed 6/6. Rust → Go jobs 160335497803
and 160335497951 show the blocked transaction could see winner next ID 7,
while an independent reader saw 6. At 23:02:44.968 UTC on December 25,
2026, job 160335497803 killed PID 6508 with first task 1048605, persisted
1048597, wire 1048601 and no withheld acknowledgment. At 23:02:45.093 the
winner still had next ID 6, zero signals and no node 6. No losing branch
was published. Go PID 6904 replayed stream 4. At 23:02:48.794 the winner had
exactly seven events and two distinct signals in order. Both cursors reached
1048615 past marker 1048613. Go → Rust jobs 160335497811 and 160335497839
recovered the Go partial commit. Rust → Rust jobs 160335497569 and
160335497847 recovered the rolled back transaction.

CI 51860905946 job 160335447905 recorded the SQLite fence test passing at
23:06:55.720 UTC. A stale shard range returned ownership lost. Wrong winner
and base DB versions each returned workflow condition failed. A mismatched
current ID returned current workflow condition failed. After those failures
the current pointer was unchanged, both original record versions remained,
and no nodes or replication task survived. Valid publication then advanced
both versions, inserted two nodes and one task and preserved the pointer.
This is a store test. The live process interruption uses the networked SQL
stores. Normal reconnect/restart 51861002095 passed 8/8 and History
compatibility 51861004804 passed. The intermediate 36a7c754 build failed
Matching's `estimates_distinct_keys` test in 51860713230. The same test
passed on 5cba9a7f without Matching changes at 23:06:45.188 UTC.

MySQL 8.4 live cut 51861888881 passed 6/6 on 004a440e, with the same Rust
tree as 5cba9a7f. Dispatch `namespace-smoke.yml` with `global_restore`,
`reset_atomic` and `reset_mysql` true. The active database trigger takes a
named lock after seeing the winning mutation inside the transaction. A separate
connection verifies isolation, the harness kills History and terminates only
the named lock holder if still connected. Rust → Go jobs 160338560438 and
160338560450, Go → Rust jobs 160338560401 and 160338560458, and Rust → Rust
jobs 160338560261 and 160338560389 all passed. At 23:10:43.360 UTC job
160338560438 stopped before task 1048605 was acknowledged, with persisted
1048597 and wire 1048601. After rollback there was no winner node 6 and no
published fork. At 23:10:47.109 Go PID 6609 had replayed on stream 5 with
seven events, two signals, no duplicates and both cursors 1048615 past marker
1048613. No schema migration or change to the pinned Go server was needed.

Full CI 51860905946 passed on 5cba9a7f. Job 160339155676 logged 330 passing
comparison rows across 15 swaps plus the 22 baseline scenarios (352/352).
Persistence 51861023408 passed the pinned Go suites against PostgreSQL, MySQL
and SQLite. Those suites cover the ordinary store interfaces. The explicit
new transaction proofs are the SQLite fence test and the two live crash
matrices above.

## Live SQL ownership and execution version checks

Actions 51869494144 on f47e6e1a5895dcdbd40b7b140410ea832c7f4831 passed
all 12 cases on December 26, 2026. The branch starts at b79d101e. Runtime
code remains identical to 5cba9a7f. Dispatch `persistence.yml` with
`reset_fences=true` to run just the disposable store checks.

| Store | Job | Four successful checks (UTC) |
| --- | --- | --- |
| PostgreSQL 17.5 | 160362991993 | 00:17:26.559–00:17:26.622 |
| MySQL 8.4 | 160362992035 | 00:17:32.825–00:17:32.891 |
| SQLite in memory | 160362991766 | 00:17:13.856–00:17:13.877 |

Each case seeds its own shard with two executions, a current pointer, a
history node and replication task 41. The test changes the durable shard
range from 10 to 11 or advances one execution's DB version from 1 to 2
before submitting a stale publication. Range mismatch returns ownership
lost. Each stale execution returns workflow condition failed with observed
version 2. The base mismatch occurs after the winner update, task insert
and both history node writes, exercising rollback of all three. A fourth
case names a different winner and requires current workflow condition failed.

After each rejection the store must return both complete execution records
and the current pointer unchanged. The test compares ordered history node
identities, transaction IDs and payloads and replication task IDs and payloads
against the original rows. A corrected retry must preserve the pointer and
prefix, advance both record versions once, leave winner/base next IDs 7/6,
produce nodes 1, 5 and 6, and leave exactly tasks 41 and 42. These are direct
store calls using synthetic payloads on live databases with the pinned Go
schemas. The separate process interruption matrices above verify signal
contents and receiver checkpoint ordering.
