# System Worker lifecycle

Base `b11f702fdb7b13d6c0fc5026501e63dc62bc3b9d`, pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Go starts global and per-namespace
workers together. Rust previously rejected both settings together. With
`worker-batch`, set `TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE` to a dedicated
`evals-` namespace and `TEMPORAL_WORKER_BATCH_NAMESPACE` to a different
tenant. Both managers must register before health becomes serving. A later
registration failure cancels and joins earlier managers. Shutdown joins both.

The lifecycle comparison keeps Go Frontend, History and Matching PIDs stable
on disposable PostgreSQL, replacing only Worker with the same implementation.
Each phase submits one public batch termination and one empty parent-close
signal. The Go global queue is in temporal-system; Rust uses an isolated
namespace, not production system queues. The test inspects executable paths,
process arguments, activity attempts, task identities and target termination.
It does not interrupt in-flight work or test a multi-member ring.

Run 52219899714 failed container readiness quoting. In 52219993804 both
Frontends rejected direct starts on temporal-sys-per-ns-tq. Use the public
batch operation rather than bypassing that restriction. Run 52221027744 was
superseded by the combined revision.

Run [52221317140](https://github.com/auenkr/temporal-rs/actions/runs/52221317140)
passed at `44f7595409aab44bce59d21fc45cca93ff5cc92f`. Go job 161487665386
and Rust job 161487665107 each recorded one parent-close activity and one
termination in each phase. Rust tenant identities changed from rust-worker-34152
to rust-worker-34285. The local argument test and server startup/drain test
both ran. This revision included name selection and rename but not mark.

Run [52222956981](https://github.com/auenkr/temporal-rs/actions/runs/52222956981)
passed the same gates at `0ff1a3acc7db50984123bc263dc52b301f12094b` including
the mark binding (Go 161492926132, Rust 161492926643). Later picks through
`4226caebb` add the isolated deletion sequence and sequential namespace
ownership comparison. Their evidence is separate: 52222790163 (five mock
sequences and replay plus 26 activity cases) and 52220973862 (both takeover
directions and cleanup). Neither is a lifecycle run at the combined tip.

Mark, name generation and rename are registered only on the scoped default registry
and reject non-local calls. They take one, two and three ordered strings respectively.
No rename event sink, deletion workflow or live namespace mutation is enabled
by this comparison. See worker-delete-namespace-name.md for mock parity.
Batch checkpoint, scheduler errors, replication cleanup and mixed executor
results in the other Worker notes are separate runs, not integrated coverage.

## Combined lifecycle, ownership and sequence

[Run 52224222119](https://github.com/auenkr/temporal-rs/actions/runs/52224222119)
passed all five jobs at `c1afbc777249ffbcbd7c3662757daf773a5d8ef7`, a
workflow-only change from `4260f88116eb0af2c8a35fa98042ae4cb8cdd4f4`.
Go lifecycle 161496992666 and Rust lifecycle 161496992398 passed both phases.
Ownership 161496992591 (Go cleanup) and 161496992737 (Rust cleanup) checked
both sequential standby orders, durable ACK 0 to 1 and source cleanup preserving
the boundary and pending row. Deletion 161496992731 compared five isolated
sequences, replayed their Rust markers in both runtimes and checked 26 mock
activity cases. No live parent, validation, concurrent election or mixed
global executor matrix is claimed for this revision.

## Combined parent validation and global executor

[Run 52225694813](https://github.com/auenkr/temporal-rs/actions/runs/52225694813)
passed 9/9 on attempt 1 at `9614e4f07aa86f0a9bef312622fe932caa5b5139`.
The Go pin is unchanged. All checks below ran on that revision:

- Lifecycle Go 161501670712 and Rust 161501670977: two phases around Worker
  restart, concurrent scoped global and tenant work, unchanged Go peers.
- Ownership Go 161501671056 and Rust 161501671052: sequential handoff with
  durable ACK and actual source cleanup. Not a simultaneous election.
- Deletion 161501671154: 12 mock validation cases (nine pre-mark rejections,
  three mark sentinels), five isolated post-validation sequences replayed in
  Rust and Go, and 26 individual mock cases. The live parent stays disabled.
- Initial Worker/History Go/Go 161501671222, Go/Rust 161501671204,
  Rust/Go 161501671270 and Rust/Rust 161501671081: opposite replacements
  with queued global tasks. Go uses temporal-system and Rust an isolated
  evals-global namespace. This is not shared production queue coverage.

The included batch first-writer fixture was not rerun. Its dedicated evidence
is 52222810935 job 161492463577, limited to the held final target. No claim
about first writer for the other targets follows from their final counts.

## Mixed election and local scheduler

[Run 52228276513](https://github.com/auenkr/temporal-rs/actions/runs/52228276513)
passed 12/12 at `76492f06f3679cf28fb4ebb3b6df8aa50fdf53dc` with the same Go
pin. The previous tip lacked both the election fixture and the permanent
application failure marker fix. This revision keeps sequential tests separate
from mixed, simultaneously running standby Workers.

- Election 161509903012 observed Go PID 6762 then Rust PID 6763 (7 and 7
  polls); 161509903330 observed Rust PID 6886 then Go PID 6885 (8 and 7).
  Port 8249 exited gracefully; the already-running 8239 took over. Both
  persisted ACK 0 then 1 and retained the ACK boundary and pending row
  after source-only cleanup. Sole poller observations cover stable windows,
  not membership convergence. Sequential jobs 161509903359 and 161509903375
  also passed.
- Scheduler 161509903347 passed 41 workflow tests and four local cases.
  Both typed duplicates recorded attempt 1, -1 ns backoff and zero actions.
  Two generic conflicts then synthetic success recorded attempt 3, zero
  backoff and one action in both runtimes. The marker correction applies to
  explicitly non-retryable application failures under a retry policy; it
  does not schedule another attempt. No real target workflow was started.
- Lifecycle 161509903405 and 161509903415, global executor 161509903348,
  161509903407, 161509903510 and 161509903549, and mock deletion 161509903445
  passed under the same isolation limits as above. No live deletion entry
  or namespace lookup integration was added.

## Local namespace lookup binding

[Run 52229791933](https://github.com/auenkr/temporal-rs/actions/runs/52229791933)
passed all 12 jobs at `334ef0b8fe4860316443fad238974fe2226f1863`.
The scoped default registry now binds GetNamespaceInfoActivity to the
metadata manager and configured current cluster. The local handler reads
ID then name and returns one NamespaceInfo JSON payload. It propagates the
resolver error directly, including the missing-namespace cause. The default
resolver uses nonzero failover version for global status, not the row flag.

Rust lifecycle 161514766095 ran both local handler tests, including remote
rejection before lookup, renamed output, denial for a global record without
replication config and preservation of the InvalidArgument cause. Both Worker
phases passed. Deletion 161514766411 passed the 23 mock comparisons, five
sequence replays and 26 individual cases. These are mock metadata and handler
checks, not an end-to-end invocation from a live parent. The deletion workflow
remains unregistered; no real namespace was marked or renamed.

## PostgreSQL lookup through the registered local activity

[Run 52232375362](https://github.com/auenkr/temporal-rs/actions/runs/52232375362)
passed job 161522895963 at `39f3e715b5bd7650f1da457dd49ec810ef97070f`,
artifact 18024771947 (Go JSON and Rust log). Run 52231738589 had matched
all ten cases but failed the formatting gate. Only formatting changed.

Pinned Go created two disposable rows on PostgreSQL 17.5 using its metadata
manager and called GetNamespaceInfoActivity directly. The runner then set
the database read-only by default and verified a new connection. Rust used
the real SQL manager and the same lookup registration as the scoped Worker.
Each synthetic workflow task had only GET_INFO available and produced one
local marker followed by completion or failure. No mark or parent was bound.

Both ID and name resolved the global row on west (active, allowed), east
(passive, denied) and removed (not a member, allowed). Both selectors
resolved the local row on east as allowed despite west being listed active.
The two absent selectors on east preserved the exact non-retryable
InvalidArgument message and NamespaceNotFound cause text. All successful
JSON fields matched. The Go cluster provider was configured by the test;
this does not exercise membership discovery, live parent dispatch, MySQL,
or any namespace mutation beyond seeding. The earlier 12-job run was on
the preceding revision, not this isolated lookup change.

## Multi-task replay through validation

[Actions 52233861851](https://github.com/auenkr/temporal-rs/actions/runs/52233861851)
passed at `3dea20618ef241bfa8a2c83710678119a789e0c2`, job 161527602067,
artifact 18026570022 (three protobuf histories and Go/Rust logs). This is a
Go-produced history comparison, unlike the synthetic post-validation replay.

An isolated probe on pinned Go services used a disposable PostgreSQL namespace,
the actual lookup activity and validateNamespace, a configured active cluster,
Nexus bypass and a non-mutating mark sentinel. Slow protection and sentinel
calls forced workflow-task boundaries. Marker completion event IDs and live
call counts are ordered lookup, protection, Nexus, mock mark:

| Selector | Completion IDs | Calls | Outcome |
| --- | --- | --- | --- |
| ID | 4, 10, 10, 18 | 1, 1, 1, 1 | Boundary |
| Name | 4, 10, 10, 18 | 1, 1, 1, 1 | Boundary |
| Protected name | 4, 10 | 1, 1, 0, 0 | FailedPrecondition |

Each history had one version marker, attempt-one local markers, no failed
or timed-out workflow task, no remote activity and no child. Two fresh Go
replayers per history left the counters unchanged. Two fresh Rust replayers
per file ran validate_and_mark with no activities registered and observed the
expected non-retryable error exactly once per replay. Namespace info matched
before and after. The probe catches that error as a result; it is not the
live deletion workflow. No mutation, full parent registration, child start,
Rust-produced history or live cross-language takeover is claimed.

## Reverse multi-task replay

[Actions 52235271584](https://github.com/auenkr/temporal-rs/actions/runs/52235271584)
passed at `666a70b9c32148426268ba0ccde2bd00f9c8c147`, job 161532044574,
artifact 18025354953 (lookup-replay-rust). The isolated Rust test worker
produced the histories on pinned Go services and PostgreSQL. Every started
workflow task had to match its producer PID identity. The producer registered
the SQL lookup and validation probe, not the live deletion workflow.

The ID and name probes each recorded completion IDs 4, 10, 10, 18 and
returned Boundary. The protected probe recorded 4, 10 and returned
FailedPrecondition. Per-case .calls files count actual SQL attempts and
guard/sentinel invocations independently of markers: one lookup and one
protection check each, then one Nexus argument check and one mock mark
only for allowed cases. The Go log's zero counters are the uninvoked Go
probe, not Rust execution counts. Both the Rust call files and Go counters
were checked before and after each of two fresh Go replays. Rust then
replayed each file twice without activity implementations. Namespace info
was unchanged. No real mark, Nexus scan, child, or live takeover was tested.
The earlier Go-produced direction remains separate at 3dea20618.

## Live takeover after a persisted lookup

[Actions 52237045204](https://github.com/auenkr/temporal-rs/actions/runs/52237045204)
passed both directions at `ed453584e031c2ed8c3e4310a88d76a6495f1366`.
Go to Rust job 161537653710 retained artifact 18026163186; Rust to Go job
161537653401 retained 18027196257. The first implementation in the artifact
name is the source; the trailing rust only means a Rust binary was built.

Both lanes used disposable Go peers and PostgreSQL. The first Worker entered
the protection check but blocked before evaluating it. After reading the
successful lookup marker from History, the harness killed and waited for that
process, then started the other runtime on the original queue. Each original
run showed a single start-to-close workflow task timeout (event 10) between
the lookup and protection markers. Task start identities changed from the
source PID to the successor PID and never switched back. No task failed.

In all six runs the source trace was lookup then blocked. The successor
never repeated lookup. ID and name reached protection, Nexus and the mock
mark exactly once on the successor (Boundary); protected name stopped after
protection (FailedPrecondition). One interrupted guard entry was retried;
this is not a claim of exactly-once activity execution across crashes.
Go and Rust each replayed every finished history twice. No parent was
registered, no real mark or child was invoked, and namespace info remained
unchanged. This tests crash recovery, not graceful drain or concurrent owners.
