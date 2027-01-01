# SQL ListConcreteExecutions during migration

Pinned Go 6f1263af4e13 common/persistence/sql/execution.go returns nil and
serviceerror.Unimplemented for every ListConcreteExecutions request. The
execution manager propagates that error before deserializing any states.
Rust's SQL store and manager already agree. Neither SQL implementation
produces a first page or a continuation token for another writer to resume.
Do not interpret this error as an empty page or a completed shard scan.

[Actions 53047205926](https://github.com/auenkr/temporal-rs/actions/runs/53047205926)
passed at f14f34818 using Persistence reset_fences=sql_rollback. PostgreSQL
17.5 and MySQL 8.4 each compared both stores and both managers on an empty
shard (230) and a shard with two surviving runs (220). Requests included
the scanner page size 100, size 1 with and without opaque binary input,
zero with JSON input and a negative size. The supplied bytes are probes,
not server-issued cursors. All 20 cases returned the exact message
`ListConcreteExecutions is not implemented` and left execution rows intact.

Keep the SQL scanner limitation in mind when interpreting migration checks.
The inventory-based checks in system-worker-executions-dry-run.md exercise
known execution keys. They cannot establish completeness of enumeration.

## Migration uses SQL visibility

The concrete listing limitation applies to the executions scanner. In pinned
Go `service/worker/scanner/executions/task.go` returns pagination errors to
the iterator and defers the task on failure. A successful empty page ends
it. In Rust the execution manager propagates the store error before decoding
states. The scanner example and the server's execution scan test explicitly
require `Err(PersistenceError::Unimplemented(_))`. The inventory dry run reads
known keys. None of these turns an unsupported SQL scan into an empty page.

Classic force replication (`listExecutionsForReplication`) and sharded
replication (`listWorkflowPageWithToken`) instead schedule ListWorkflows and
ShardedListWorkflows. Go `service/worker/migration/activities.go` calls
Frontend ListWorkflowExecutions. The handler resolves the namespace and
forwards query, page size and opaque token to the visibility manager. Its
SQL store calls listExecutionsInternal. Rust migration/classic.rs and
migration/sharded.rs own pagination. The opt-in global/migration/list.rs
binding calls Frontend once per page and propagates errors before converting
the response. Rust Frontend's workflow_handler/visibility.rs delegates to
visibility as well. See dec29-worker-list.md for the separate worker replay
and live activity checks. The SQL comparison below is at the manager layer.

Use Persistence `visibility_close_tie=true` for TestRustVisibilityCloseTie.
The two managers read the same mixed-writer rows. Each page compares ordered
messages and tokens, alternating which implementation supplies the cursor
and testing both starting directions. Independent first-page query clocks
are checked within a minute and normalized only for comparison. Later tokens
must match byte for byte. A page size sequence of 1, 3, 2, 1000 consumes six
matching runs and then a successful empty page. Sizes 2, 1, 1000 finish on
a partial page. A missing workflow type returns no rows and no token on the
first request. These are successful visibility results, distinct from the
concrete store error above.

[Actions 53047987894](https://github.com/auenkr/temporal-rs/actions/runs/53047987894)
passed at 406e76031. The focused selector logged 80 variable-size cases
across PostgreSQL default and pgx, MySQL and SQLite (five queries, two size
sequences and two starting directions per configuration). Fixed sizes 1, 2
and 4 also passed. No production change was needed.

## Live migration-shaped Frontend handoff

[Actions 53049133862](https://github.com/auenkr/temporal-rs/actions/runs/53049133862)
passed at 207dc8ccf. Dispatch Persistence with only
`reset_fences=migration_frontend`. The live job uses disposable PostgreSQL
17.5 and the pinned Go services. Only Frontend changes, from Go PID 13367
to Rust PID 13549 to Go PID 13601 in this run. The probe checks executable
identity and unchanged peer PIDs, and opens a fresh gRPC connection each time.
The migration-frontend-probe artifact includes the formatted source built on
the runner and the result log.

Seven starts through Go Frontend supply the expected identities. Three
matching runs are terminated, three remain open and a seventh has a different
workflow type. Wait for visibility counts before querying. Send
ListWorkflowExecutions with the namespace, workflow type query, preemptable
caller metadata, redirection disabled and unmodified response cursors.
Go to Go, Go to Rust, Rust to Rust and Rust to Go all returned 2, 1, 3 and
0 rows for sizes 2, 1, 3 and 1000. Each traversal matched all six expected
workflow/run pairs exactly once, in the same order and with matching start
and close times at microsecond precision. Each process also returned no rows
and no cursor for a missing type. The test exercises the Frontend RPC and SQL
visibility directly. It does not run replication activities or migrate data.

## Pinned ListWorkflows activity restart across Frontend replacement

[Actions 53050305171](https://github.com/auenkr/temporal-rs/actions/runs/53050305171)
passed at c4af60a33 with `reset_fences=migration_frontend` on PostgreSQL 17.5.
The job builds an isolated Go test binary in the pinned migration package.
Each invocation calls the actual `activities.ListWorkflows` with a loopback
Frontend client. No shared task queue poller or downstream replication client
is attached to the probe. The migration-frontend-probe artifact contains the
captured activity payloads under results/migration-capture and a PID log.

For each direction the first process saved two targets and a cursor before
Frontend replacement. Two fresh processes independently read that checkpoint
and obtained byte-identical one-target payloads including the cursor. The
second result alone fed the three-target page and subsequent empty page.
All ten process IDs were distinct. Both traversals matched the six seeded
workflow/run pairs in order, omitted the excluded type, used workflow
archetype zero and matched the last present start and close times per page.
Terminal payloads had an empty execution list, null cursor and zero times.

This verifies process restart from a captured activity result. The fixture
does not exercise Temporal's activity scheduling or retry policy, workflow
history recovery, or replication delivery. Namespace replication providers
and service defaults remain unchanged.

## Temporal history replay and scheduled listing activities

[Actions 53051236983](https://github.com/auenkr/temporal-rs/actions/runs/53051236983)
passed at d5f444e9e on disposable PostgreSQL 17.5. The same Persistence
`reset_fences=migration_frontend` selector now also runs a small SDK workflow
with the pinned Go ListWorkflows activity and an append-only CaptureTargets
activity. Each direction has its own UUID-scoped namespace/queue combination.
No probe polls a shared queue or registers a replication delivery activity.

The first SDK process waits until history records both first-page activities
and a completed workflow task blocked on a signal. It then stops. After the
Frontend swap a new SDK process with sticky caching disabled signals the
same workflow run. Only the run ID is read from disk to address that run.
The workflow obtains the page cursor from history. The expected identities
passed to the test are assertions only. Capture files are never a cursor
source for this test. The earlier direct-call fixture remains separate.

Go to Rust Frontend kept run 01a2ce50-9e22-78bb-bba1-d39775813597 across
worker PIDs 6933 and 7038. Rust to Go kept 01a2ce50-b441-7b29-a037-5e97aee8e6fb
across 7046 and 7145. Each history matched every scheduled cursor against
the preceding list completion, with pages of 2, 1, 3 and 0 rows. All seven
activity starts were first attempts. Three capture completions produced
exactly the six ordered workflow/run pairs once each. Both histories ended
in WorkflowExecutionCompleted with no failed or timed-out workflow tasks.
The migration-frontend-probe artifact includes pre/post histories, run IDs,
JSONL effects and process logs. No Rust discrepancy or blocker surfaced.
This exercises Go SDK worker replacement across Frontends, not replacement
of the migration provider or the full force-replication workflow.

## Page two received but never reported

[Actions 53052037615](https://github.com/auenkr/temporal-rs/actions/runs/53052037615)
passed at d8b13cec2 with `reset_fences=migration_frontend` on disposable
PostgreSQL 17.5. After history records page one and its two captured targets,
the first worker signals the workflow to schedule page two. Inside the private
activity wrapper the pinned Go ListWorkflows call returns successfully, the
probe saves the observation, and the process exits with code 73 before the
SDK can report completion. Only this page allows two attempts. The new worker
waits for Temporal to retry without sending another signal or scheduling a
second request. Observation files are assertions only, never retry inputs.

| Frontends | Workflow run | Worker PIDs |
| --- | --- | --- |
| Go to Go | 01a2ce57-d9e5-7e0c-a597-e87286e6ec0e | 7775 to 7783 |
| Go to Rust | 01a2ce58-019a-7c88-80c9-fa56200b5603 | 7907 to 8015 |
| Rust to Go | 01a2ce58-2b06-7bef-a1e7-d283d631eebb | 8103 to 8204 |

In each run activity 21 retained its ID and page-one cursor. History showed
attempt 2 with a prior start-to-close timeout. Both observations matched the
single recorded page-two result, including its continuation. Four completed
listings and three append-only captures ended in WorkflowExecutionCompleted.
The three six-line JSONL files in migration-frontend-probe were byte-identical
(SHA-256 69f872252840ff22eace6fe2d896255ea655532dd51f196888388cfd10b5a24e).
This covers loss before a read result is reported, not a crash during a
downstream write. No replication client, shared polling or Rust fix was needed.

## Scheduled replay and retry on MySQL 8.4

[Focused Actions run 53053113810](https://github.com/auenkr/temporal-rs/actions/runs/53053113810)
passed at `68ca69e88` with `reset_fences=migration_mysql`. The job used
pinned Go `6f1263af4` for schema setup, History, Matching and the migration
activity. Only Frontend changed on the same disposable MySQL databases.
The recorded-page test now also has a Go-to-Go control. Actions compares
both mixed captures byte for byte with each corresponding control.

| Frontends | Recorded page replay run | Unreported page retry run |
| --- | --- | --- |
| Go to Go | 01a2ce5f-5c3d-737e-b57d-956ab6902d28 | 01a2ce5f-5ebd-7758-8000-e83206fcb395 |
| Go to Rust | 01a2ce5f-8406-7757-952e-df4def234957 | 01a2ce5f-85bc-78e0-aa5b-22e9bd0564f1 |
| Rust to Go | 01a2ce5f-ac21-7b57-a337-0487120c7da0 | 01a2ce5f-ade2-7ce4-8ba8-ca7c0c17920d |

All three retries kept activity ID 21 and the page-one cursor across the
start-to-close timeout. Attempt two returned the same page and continuation.
All six histories completed with four list results, an empty final cursor,
three captures and no failed or timed-out workflow tasks. Each JSONL held
the same six targets in order without duplicates (SHA-256
`6fe0c5d0b9f594beb710bdf1ccfba21dd4ed246d2c24de7347dde25efd0ce927`).
No Rust divergence surfaced. This exercises SQL visibility through
ListWorkflowExecutions on stable seed data. SQL ListConcreteExecutions
remains unimplemented. Private queues and file captures exclude replication
delivery, downstream write recovery and moving cursors between backends.

## Tied SQL timestamps across page boundaries

At `238b6d576`, [MySQL 8.4](https://github.com/auenkr/temporal-rs/actions/runs/53053942398)
and [PostgreSQL 17.5](https://github.com/auenkr/temporal-rs/actions/runs/53054696180)
passed `migration_mysql_ties` and `migration_postgres_ties` respectively.
Dispatch these sequentially because Persistence cancels concurrent runs on
one branch. The ordinary migration selectors retain their open/closed mix.

After all six seeds terminate, the tied fixture changes only their disposable
visibility projections, scoped by namespace, workflow and original run ID.
All start at 03:04:05.123456 UTC and close at 03:04:06.111110 UTC on
2025-01-02. Synthetic UUIDs share the first 34 characters. In seed order
their suffixes are `ff 09 b0 0a a9 10`. Pinned Go and both Frontend swaps
returned `09 0a | 10 | a9 b0 ff | empty`, matching the independently checked
ascending run-ID tie break and exact workflow/run pairs. This exercises
`run_id > cursor` when both timestamp comparisons are equal.

On each store Go to Go, Go to Rust and Rust to Go completed recorded replay
and interrupted page-two retry. All six retries kept activity 21 and the
same page-one cursor across attempts 1 and 2 after a start-to-close timeout.
All 12 six-row captures had SHA-256
`96c79444c04f93fbe2b981b6c144afe644f9e733670f28f1d2437b69d7de01b6`.
No Rust change was indicated. Scheduling uses real Temporal history on
private queues. The synthetic target IDs exist only in visibility, so this
fixture cannot verify target history lookup or replication delivery.

## Real target histories after interrupted listing

Commit `3e88dd1b6` supersedes the synthetic UUID fixture above. Both `_ties`
selectors now retain every server-issued run ID and root run ID. They start
workflow suffixes in order `5 1 4 2 0 3`, wait for six terminations, then tie
only visibility timestamps. History keeps the original event times. The
private listing worker reads the append-only capture after page-two retry
and completion. For each unique pair it calls SDK GetWorkflowHistory through
the active Frontend with the explicit run ID. The start event must match the
workflow ID, original run ID and MigrationSeed type. The final event must be
a termination with reason `migration fixture`.

| Backend | Focused run | Target lookups | SHA-256 of each of six captures |
| --- | --- | --- | --- |
| MySQL 8.4 | [53055480935](https://github.com/auenkr/temporal-rs/actions/runs/53055480935) | 18 passed | `1528c7f405836d1e00ab72498aade5acdd1b6f2b692bf087e919649134427e63` |
| PostgreSQL 17.5 | [53056213585](https://github.com/auenkr/temporal-rs/actions/runs/53056213585) | 18 passed | `3f43ac6ea7344a680f139aced09b4fc318a8c02976898a62ff30c012a4af06b3` |

Go to Go, Go to Rust and Rust to Go each resolved all six three-event
histories once per retry case. Both stores returned `5 1 | 4 | 2 0 3 | empty`
without duplicates. Compare captures within one seeded database because
independent runs allocate different IDs. Pinned Go supplied History in all
cases. No Rust discrepancy surfaced. This checks read-only target resolution
and excludes replication delivery and timestamp equality with History.

## Sequential History and Frontend handoffs

At `e5be8d83c`, `migration_mysql_history_ties` and
`migration_postgres_history_ties` extend the real-target fixture. Run them
sequentially on one branch. The original `_ties` selectors retain Go History.

| Backend | Focused Actions run | History PIDs Go → Rust → Go | Target reads |
| --- | --- | --- | --- |
| MySQL 8.4 | [53057048586](https://github.com/auenkr/temporal-rs/actions/runs/53057048586) | 6411 → 6664 → 6873 | 18 |
| PostgreSQL 17.5 | [53057586015](https://github.com/auenkr/temporal-rs/actions/runs/53057586015) | 6813 → 7152 → 7441 | 18 |

After page two returns without reporting completion, swap History first on
the way to Rust and Frontend first on the way back. This keeps Go Frontend
available for the History membership barrier. SwapHistory waits for process
exit and ring removal before reusing the address, then verifies the binary.
Only the requested PID may change at each step. Both directions retained
activity 21 and its cursor through start-to-close timeout and attempt two.

Per backend the pinned Go control saved six deterministic History protobufs
in `migration-frontend-probe`. After Go → Rust, Rust History served all six
through Rust Frontend. After Rust → Go, replacement Go History served them
through Go Frontend. All 24 post-handoff reads matched their respective
control byte for byte, including start identities and terminal events. The
six ordered capture files per backend were identical with no duplicates.
No Rust discrepancy surfaced. The targets were originally closed by Go.
Only visibility timestamps were tied. These private-queue checks exercise
listing recovery and target reads without replication delivery.

## Rust-written targets recovered by Go and Rust

At `bffeb99cd`, dispatch `migration_mysql_reverse_history_ties` and
`migration_postgres_reverse_history_ties` sequentially. The Go Frontend first
creates and terminates one excluded control with pinned Go History, then
routes all six selected starts and terminations to Rust History. Both writers
must preserve the requested caller identity, binary start input and terminal
details (including NUL and 0xff), workflow ID, original run ID, type and
reason. Each history contains start, workflow task scheduled and termination.
The probe saves deterministic `rust-writer-*.pb` snapshots before releasing
Rust ownership. Only visibility timestamps are tied after Go takes over.

| Backend | Actions | History PIDs from Rust writer through Go → Rust → Go | Workflow suffixes by page |
| --- | --- | --- | --- |
| MySQL 8.4 | [53058370216](https://github.com/auenkr/temporal-rs/actions/runs/53058370216) | 6397 → 6455 → 6660 → 6850 | 0 5 / 4 / 1 2 3 / empty |
| PostgreSQL 17.5 | [53058875315](https://github.com/auenkr/temporal-rs/actions/runs/53058875315) | 6615 → 6688 → 6977 → 7270 | 1 2 / 5 / 3 0 4 / empty |

All 36 post-retry reads matched the corresponding original Rust snapshot.
Both mixed transitions also matched the pinned Go recovery snapshots in full.
Each store produced six identical ordered JSONL captures with no duplicate
or excluded target. Fresh run IDs determine ordering within each store.
No Rust discrepancy surfaced. The target writer used Go Frontend. The
listing retries switched both services sequentially on private queues and
captured files only, without replication delivery.

## Completed workflows written through Rust Frontend and Rust History

At `740d57273`, dispatch `migration_mysql_completed_history_ties` and
`migration_postgres_completed_history_ties` sequentially. Both executable
paths are checked before the private Go SDK worker creates workflows.
Pinned Go Frontend and History run the excluded control. Rust Frontend and
History then run six selected workflows with an actual TransformSeed activity.
Matching and SDK workers stay Go. Eager activity execution is disabled.

| Backend | Actions | Rust writer Frontend / History PIDs | Recovery History PIDs Go → Rust → Go |
| --- | --- | --- | --- |
| MySQL 8.4 | [53059781209](https://github.com/auenkr/temporal-rs/actions/runs/53059781209) | 7218 / 7136 | 7244 → 7462 → 7650 |
| PostgreSQL 17.5 | [53060541273](https://github.com/auenkr/temporal-rs/actions/runs/53060541273) | 7352 / 7254 | 7414 → 7711 → 8002 |

Each Rust run matched the Go control's 11 event types in order, activity ID,
and encoded workflow input, activity input, activity output and completion
result. Each payload was independently checked against its expected binary
value, including NUL and 0xff. The probe verifies the actual run and workflow
IDs, task queue, activity attempt and event references for each run.

All 36 post-retry reads matched deterministic serialization of the same
run's complete pre-handoff History protobuf. This measures persisted events
as returned by the API, without comparing physical SQL blob encodings.
Each backend produced six identical capture files in tied visibility order
with no duplicate targets. No Rust discrepancy surfaced. The workflow
uses private queues and file capture only. No replication delivery occurs.

## Rust Matching alongside Rust Frontend and History

At `f0daa9911`, run `migration_mysql_matching_completed_history_ties` and
`migration_postgres_matching_completed_history_ties` sequentially. The worker
uses private namespace-specific queues. After the Go control worker exits,
replace Matching, History and Frontend in that order, checking executable
identity before polling. After Rust seed completion, restore Go in reverse
order. Repeat those sequential replacements during the interrupted listings.

| Backend | Actions | Rust writer Frontend / History / Matching PIDs | Matching recovery Go → Rust → Go |
| --- | --- | --- | --- |
| MySQL 8.4 | [53061486096](https://github.com/auenkr/temporal-rs/actions/runs/53061486096) | 7880 / 7813 / 7798 | 8000 → 8171 → 8466 |
| PostgreSQL 17.5 | [53062230174](https://github.com/auenkr/temporal-rs/actions/runs/53062230174) | 7744 / 7624 / 7609 | 7934 → 8218 → 8669 |

On each backend, Go SDK interceptors counted nonempty poll replies by run
and workflow task started event ID or activity ID. The activity handler
counted invocations independently. After worker shutdown the exact expected
map matched, with two workflow tasks, one activity delivery and one execution
per run for the Go control and all six Rust seeds. The 11-event sequence
and four binary payloads matched Go. All 18 recovered histories per store
matched the Rust originals, and all six ordered capture files per store
were identical. No Rust discrepancy surfaced. Delivery counts cover the
seed workers' polling lifetime. The listing probe separately expects the
intentional page-two timeout and retry. No shared polling or replication
delivery was used.

## In-flight handoff after durable scheduling and before pickup

At `ea75a87c8`, dispatch `migration_mysql_inflight` and
`migration_postgres_inflight` sequentially. Each disposable cluster first
runs an uninterrupted pinned Go control. A workflow-only Go SDK worker on a
private queue then records event 5 (ActivityTaskScheduled) with eager pickup
disabled. After the worker stops, the probe reads `tasks` and `tasks_v2`
for that queue and decodes AllocatedTaskInfo. Exactly one row must match
the workflow ID, run ID and scheduled event ID before any replacement.
The first process received one workflow task and no activity deliveries.

| Store | Actions | Go → Rust run | Rust → Go run |
| --- | --- | --- | --- |
| MySQL 8.4 | [53063403693](https://github.com/auenkr/temporal-rs/actions/runs/53063403693) | 01a2ceb2-101c-7323-af48-53089d128b99 | 91c6305c-e382-4244-b278-abbd49301018 |
| PostgreSQL 17.5 | [53063979785](https://github.com/auenkr/temporal-rs/actions/runs/53063979785) | 01a2ceb6-68a2-7dea-a47b-d16b7020e865 | 6a15bd64-b877-4227-a965-31c0607534c3 |

Matching, History and Frontend switch one at a time toward Rust and in
reverse order toward Go. The driver checks all three executables before
starting a fresh worker. It attaches by original run ID without starting
another workflow. All four runs preserved the first five events and matched
the Go control's 11-event sequence, activity ID and four binary payloads.
Each replacement worker received one activity on attempt one, executed it
once and received one final workflow task. Each history contained one
activity completion and one workflow completion. The artifact retains
`.run`, `.before.pb` and `.after.pb` per direction. No lost task, duplicate
delivery or Rust discrepancy surfaced. This covers graceful replacement
before pickup, excluding recovery of an already executing activity.

## Live activity heartbeat across three-service handoffs

At `90b1751b4`, dispatch `migration_mysql_heartbeat_inflight` and
`migration_postgres_heartbeat_inflight` sequentially. The original `_inflight`
selectors still test an unpolled activity. Each new job runs a pinned Go
control on its own queue, then keeps one SDK process and activity invocation
alive per direction. The activity records binary progress and blocks. A
ready marker follows observation of the started activity and its heartbeat
in DescribeWorkflowExecution. The driver replaces the three services one
at a time, verifies the replacement executables and releases the SDK probe.
Before allowing completion, the probe reads the same run through the new
owner and checks the heartbeat bytes, heartbeat and start timestamps,
worker identity, activity ID, started state and attempt one. No heartbeat
is reissued to populate the replacement. The token stays in memory.

| Backend | Actions | Go → Rust run | Rust → Go run |
| --- | --- | --- | --- |
| MySQL 8.4 | [53064926859](https://github.com/auenkr/temporal-rs/actions/runs/53064926859) | 01a2cec0-dfaa-7c7c-a06f-8dceb7d6b8e8 | 935abc89-bf98-4d04-8a57-b87238723a3c |
| PostgreSQL 17.5 | [53065849601](https://github.com/auenkr/temporal-rs/actions/runs/53065849601) | 01a2cec5-ff1c-7eb8-a92c-3e5e775cd954 | e6f90dfd-062c-4006-b6ff-7c18e313e309 |

All four swaps retained the poll token through the SDK handler and successful
completion RPC. Each run had two workflow task deliveries, one activity
delivery, one invocation and one successful completion. Every event visible
before replacement was protobuf-equal in the final history. All 11 event
types in order, the activity ID and four encoded payloads matched Go. The
artifact retains complete histories. Independent runs have their own IDs
and times. No Rust discrepancy surfaced. This covers graceful handoff with
a live worker inside the heartbeat timeout, excluding worker loss or expiry.

## Worker loss after a confirmed heartbeat

At `391a4bacc`, dispatch `migration_mysql_loss_heartbeat_inflight` and
`migration_postgres_loss_heartbeat_inflight` sequentially. The live-worker
and unpolled selectors keep their previous behavior. Each job includes a
pinned Go worker-loss control with no service replacement. The new workflow
allows two attempts with a 30-second heartbeat and 100-second start-to-close
timeout. The first worker confirms the binary heartbeat through Describe,
checks one delivery and invocation with no completion, saves the run ID and
five-event prefix, then exits with status 74 while the handler is blocked.

| Backend | Actions | Go → Rust run | Rust → Go run |
| --- | --- | --- | --- |
| MySQL 8.4 | [53066996261](https://github.com/auenkr/temporal-rs/actions/runs/53066996261) | 01a2cecf-e68f-73f4-97c1-d61cd8bf56e8 | 02635169-8da3-403e-9d05-92cc97f6fa76 |
| PostgreSQL 17.5 | [53067843929](https://github.com/auenkr/temporal-rs/actions/runs/53067843929) | 01a2ced6-6772-7b9b-8116-5b2cab464fe9 | bf074cea-2397-4598-89fe-c4d1c5b36192 |

Before polling, the new worker verifies the original worker identity,
started state, attempt one and saved progress through the replacement
services. It attaches to the same run and waits for Temporal's timer.
All four swaps and both controls received the exact binary progress through
SDK GetHeartbeatDetails on attempt two. Each retry had one delivery, one
invocation and one successful completion. The recorded activity start
identified attempt two with a prior heartbeat timeout. The original five
events were unchanged. The final 11-event sequence, activity ID and four
encoded payloads matched the corresponding Go control. No Rust discrepancy
surfaced. The test covers worker loss with graceful sequential service
replacement and private queues. It does not exercise service crashes or
external activity side effects.

## Isolated History crash after confirmed heartbeat and worker loss

At `372dfd324`, dispatch `migration_mysql_crash_loss_heartbeat_inflight` and
`migration_postgres_crash_loss_heartbeat_inflight` sequentially. These opt-in
jobs include the crash in the pinned Go → Go control. After the SDK worker
confirms the heartbeat and exits with code 74, CrashService kills History
and waits for cmd.Wait. The driver checks that the old PID is absent from
both /proc and the cluster registry before RecoverHistory starts a new
owner and verifies the executable. All other server PIDs must stay fixed.

| Backend | Actions | History PIDs Go → Go → Rust → Go | Fixed Go Frontend / Matching / Worker |
| --- | --- | --- | --- |
| MySQL 8.4 | [53068964328](https://github.com/auenkr/temporal-rs/actions/runs/53068964328) | 6555 → 6669 → 6912 → 7143 | 6556 / 6544 / 6557 |
| PostgreSQL 17.5 | [53069691860](https://github.com/auenkr/temporal-rs/actions/runs/53069691860) | 6904 → 7061 → 7446 → 7850 | 6905 / 6887 / 6906 |

All six runs recovered the pending attempt before expiry with identical
activity ID, start time, heartbeat time and binary progress. The saved
`.pending.pb` is an assertion input only. After the heartbeat timeout the
fresh SDK worker read progress through GetHeartbeatDetails on attempt two.
One invocation per attempt, zero first-attempt completions and one retry
completion were observed. The original five events were protobuf-equal in
the final history. The 11-event sequence, activity ID and four encoded
payloads matched each backend's Go crash control. No Rust discrepancy
surfaced. This tests isolated process loss on private queues with the SQL
server running and no external activity side effects.

## Controlled SQL restart between History owners

At `62d4980a3`, dispatch `migration_mysql_restart_crash_loss_heartbeat_inflight`
and `migration_postgres_restart_crash_loss_heartbeat_inflight` sequentially.
After heartbeat confirmation, SDK worker loss and History reaping, the probe
restarts the current job's SQL service by full container ID. It checks the
image and published port, a changed start time and a successful membership
read before launching replacement History. The database container and its
storage are reused. Other migration selectors keep their original behavior.

| Backend | Actions | History PIDs Go → Go → Rust → Go | Fixed Go Frontend / Matching / Worker |
| --- | --- | --- | --- |
| MySQL 8.4 | [53070851754](https://github.com/auenkr/temporal-rs/actions/runs/53070851754) | 6488 → 6918 → 7476 → 8020 | 6489 / 6477 / 6490 |
| PostgreSQL 17.5 | [53071556979](https://github.com/auenkr/temporal-rs/actions/runs/53071556979) | 6768 → 7120 → 7710 → 8286 | 6769 / 6752 / 6770 |

Each of six restarts preserved all three companion host IDs. Each role
advanced its SQL cluster_membership heartbeat beyond the first post-restart
read, confirming fresh writes from the surviving services. Attempt one had
no completion. Attempt two received the original heartbeat progress after
the heartbeat timeout and completed once. Each original five-event prefix
survived unchanged. All final 11-event sequences and four binary payloads
matched the backend's Go control. No Rust discrepancy surfaced. This covers
controlled database restart with retained storage, excluding power loss,
volume replacement and failover to another SQL host.

## Live History reconnect after controlled SQL restart

At `a6e3743cc`, dispatch `migration_mysql_live_loss_heartbeat_inflight` and
`migration_postgres_live_loss_heartbeat_inflight` sequentially. Each job
runs a Go control and then switches History once to Rust between cases.
Each owner stays live from workflow creation through SDK worker loss,
restart of the same SQL container, retry and completion of a fresh workflow.
The driver checks the Linux History PID and process start ticks before loss,
after recovery and after fresh work. Go Frontend, Matching and server Worker
keep their PIDs and write fresh membership heartbeats under the same host IDs.

| Backend | Actions | Go History PID / start ticks | Rust History PID / start ticks |
| --- | --- | --- | --- |
| MySQL 8.4 | [53072552919](https://github.com/auenkr/temporal-rs/actions/runs/53072552919) | 6330 / 75508 | 6978 / 79312 |
| PostgreSQL 17.5 | [53073273221](https://github.com/auenkr/temporal-rs/actions/runs/53073273221) | 7328 / 25841 | 8055 / 29664 |

All four cases retained the pending activity's identity, timestamps and
binary heartbeat progress. After heartbeat expiry the SDK received that
progress on attempt two and completed once. The five-event prefix survived
unchanged. Both retry and fresh runs matched their respective Go controls
for 11 event types, activity ID and four binary payloads. After a distinct
new workflow completed, a new SDK process reread the recovered run's full
History and verified protobuf equality with the saved completion snapshot.
No Rust discrepancy surfaced. The restart retained database storage and
used private queues. These checks establish continued reads and writes,
without measuring transient connection errors or testing database failover.

## Bounded starts through SQL downtime with live History

At `9a2a01eb4`, focused [MySQL 8.4](https://github.com/auenkr/temporal-rs/actions/runs/53074498233)
and [PostgreSQL 17.5](https://github.com/auenkr/temporal-rs/actions/runs/53075385225)
passed against pinned Go `6f1263af4`. Use `migration_mysql_starts_live_loss_heartbeat_inflight`
or `migration_postgres_starts_live_loss_heartbeat_inflight` in Persistence.
Each case keeps History alive and uses Go Frontend, Matching and Worker.
Only the private runner SQL container stops and starts with its storage intact.

Two starts followed confirmed container exit. A third raced the start command.
All three were retried in order once SQL membership was readable. Each call
had an 800 ms budget with gRPC retry disabled. The table gives client status
and elapsed milliseconds in call order. U means Unavailable, D means
DeadlineExceeded and OK means success.

| SQL | History | Stopped | Restart window | Readable |
| --- | --- | --- | --- | --- |
| MySQL | Go | U 499, U 518 | U 475 | U 474, OK 349, U 467 |
| MySQL | Rust | D 801, D 800 | D 800 | OK 333, OK 16, OK 23 |
| PostgreSQL | Go | U 498, U 511 | U 516 | U 443, U 461, OK 9 |
| PostgreSQL | Rust | D 800, D 800 | OK 221 | OK 769, OK 22, OK 5 |

After pending activity recovery, all 24 reconciliation and replay RPCs
succeeded in 2–7 ms. Each request retained its workflow and request IDs.
Every successful response for each request agreed on the run. On unpolled
queues, the start and task scheduling events had sequential IDs and the
expected queue, start identity, type, binary input and original run. Explicit
termination preserved both events and added only the expected termination.
A second read matched the entire closed protobuf. SQL independently showed
exactly one execution per workflow with that run ID and next_event_id 4.
All four cases then completed a fresh workflow and reread the recovered one.

The status difference is client-visible. One timed outage per case cannot
establish a server error mapping defect, latency distribution or whether an
ambiguous call committed before retry. The restart window includes container
startup and races readiness. No durable mismatch justified a Rust change.

## Where the outage deadline expires

Focused [MySQL](https://github.com/auenkr/temporal-rs/actions/runs/53076341092)
and [PostgreSQL](https://github.com/auenkr/temporal-rs/actions/runs/53077034389)
passed at `1294f7a0a`. Select `migration_mysql_trace_starts_live_loss_heartbeat_inflight`
or `migration_postgres_trace_starts_live_loss_heartbeat_inflight`. The private
Go server build overlay logs each generated History client Invoke in Go
Frontend. Join `sql-history-trace.log` to `migration-frontend.log` by request
ID and start_us within the down call window, since recovery reuses IDs.
Both calls ran sequentially before container start. One sample per cell.

| Database | History | 800 ms budget | 5000 ms budget | Frontend calls per request |
| --- | --- | --- | --- | --- |
| MySQL | Go | Unavailable 494 ms | Unavailable 519 ms | 4 |
| PostgreSQL | Go | Unavailable 505 ms | Unavailable 497 ms | 4 |
| MySQL | Rust | DeadlineExceeded 800 ms | DeadlineExceeded 5001 ms | 1 |
| PostgreSQL | Rust | DeadlineExceeded 800 ms | DeadlineExceeded 5000 ms | 1 |

Go History returned `shard status unknown` on each invocation in 43–98 ms.
Pinned `service/history/shard/context_impl.go` defines that as Unavailable
for initialized or acquiring shards. Frontend retried three times per start
and returned while client contexts remained live. `status.Code` on the
already converted internal errors prints Unknown, so use the error message
and client status for interpretation, not that field as a wire status.

Against Rust each single Frontend invocation ended with `context canceled`
after 799.4/5000.4 ms on MySQL and 799.2/5000.5 ms on PostgreSQL. Three
outer contexts reported deadline expiry. The PostgreSQL 5 s outer context
still read nil at return, so which timer fired first there is unresolved.
The delay tracks the propagated deadline without an earlier History error
or Frontend retries. This isolates a pending RPC, without identifying its
internal wait or proving a Rust status conversion bug. Rust already maps
initialized/acquiring shards to Unavailable in `shard/context.rs`. Avoid
changing pool or RPC defaults on this evidence. All 12 stable-ID requests
again had one SQL run each, exact histories and subsequent fresh progress.

## Refused connections during History branch creation

At `3086b0dd4`, [MySQL](https://github.com/auenkr/temporal-rs/actions/runs/53078077138)
and [PostgreSQL](https://github.com/auenkr/temporal-rs/actions/runs/53078730874)
traced the pending Rust call through engine lookup, the IO permit, shard
readiness and transaction acquisition. In `sql-rust-wait.log` use workflow ID
through `stage=acquired`, then the detached task ID to follow `stage=pool`.
Both short and long requests reached the pool within milliseconds. Neither
got a connection during downtime. MySQL waited before `AppendHistoryNodes`
and PostgreSQL before the guarded `CreateWorkflowExecution` transaction.
The MySQL short write continued after client expiry until the detached
write timeout. Shard acquisition had succeeded before the pool wait.

Pinned Go `service/history/shard/context_impl.go` calls `errorByState` in
`CreateWorkflowExecution`. `handleWriteErrorLocked` can transition to lost
on an uncertain write, so acquiring shards promptly return Unavailable.
Rust `shard/write.rs` and `shard/context.rs` have equivalent checks, but
SQLx 0.8.6 `pool/inner.rs` retries ConnectionRefused inside acquisition.
Until the pool returns, the write cannot report failure to shard handling.

At `6379024d5` new branch transactions use an opt-in SQLx acquisition that
returns a refused dial before BEGIN. The vendored crate's provenance and
patch surface are in `rust/vendor/sqlx-core/TEMPORAL.md`. The shared
new-branch append path also applies to other callers creating a branch.
Normal pool acquisitions, SQLite, timeouts, other dial failures, transaction
ordering and existing Temporal retry policies are unchanged.

| Focused rerun | Go 800 ms / 5 s | Rust 800 ms / 5 s |
| --- | --- | --- |
| [MySQL](https://github.com/auenkr/temporal-rs/actions/runs/53079515256) | 508 / 448 ms | 334 / 353 ms |
| [PostgreSQL](https://github.com/auenkr/temporal-rs/actions/runs/53080202885) | 478 / 530 ms | 353 / 323 ms |

All eight confirmed-down calls returned Unavailable with live contexts.
Each had four Frontend-to-History attempts. Rust first reported connection
refused, then shard status unknown three times. The trace selectors above
now require retries and a server error before expiry. Across the two runs
all 12 stable requests had one execution row each, exact three-event
histories and consistent run IDs. All four heartbeat recoveries and fresh
workflows passed. This covers explicit TCP refusal on stopped containers.
It does not establish behavior for dropped packets or exhausted pools.

## Pool exhaustion and release with live History

From `6296d98cf`, focused runs at `d73520bae` passed on
[MySQL 8.4](https://github.com/auenkr/temporal-rs/actions/runs/53081856434)
and [PostgreSQL 17.5](https://github.com/auenkr/temporal-rs/actions/runs/53082949202).
Use `migration_mysql_pool_starts_live_loss_heartbeat_inflight` or
`migration_postgres_pool_starts_live_loss_heartbeat_inflight`. SQL stays up.
Only the disposable History processes get the fixture directory. Build-time
hooks cap the tested pool at four and hold four real connections concurrently.
Go witnesses a new-branch transaction with all slots occupied and a pool-wide
WaitCount increase. Rust observes Pending on the branch acquisition future.
The Go counter can include background requests. Marker polling synchronizes
release with observed contention or the RPC result. No production settings
or dependency changes are required for this comparison.

| SQL | History | Early release, 5 s budget | Held through 800 ms | Same-ID retry | Next contended start |
| --- | --- | --- | --- | --- | --- |
| MySQL | Go | OK 16 ms | DeadlineExceeded 801 ms | OK 7 ms | OK 13 ms |
| MySQL | Rust | OK 16 ms | DeadlineExceeded 800 ms | OK 12 ms | OK 18 ms |
| PostgreSQL | Go | OK 14 ms | DeadlineExceeded 800 ms | OK 9 ms | OK 14 ms |
| PostgreSQL | Rust | OK 15 ms | DeadlineExceeded 800 ms | OK 9 ms | OK 17 ms |

The late release follows the client result, then the identical request is
retried immediately. Reconciliation after heartbeat recovery gives detached
work time to finish. All 12 workflow IDs had one SQL execution row each,
next_event_id 4, consistent successful run IDs, the expected two-event open
history and one termination with an unchanged prefix and exact reread.
All four cases completed a fresh workflow and checked out all four permits
again simultaneously. No capacity loss or late duplicate was observed.
These single trials do not measure fairness under sustained load or identify
which attempt first committed an ambiguous start.

### Smaller alternatives to the SQLx core patch

Source review of pinned 0.8.6 found no equivalent public switch. In
`src/pool/inner.rs` acquisition waits for a permit and validates idle
connections before dialing. A refused dial is handled inside `connect`.
The opt-in patch changes only that error branch. `try_acquire` and
`try_begin` can return None while all slots are legitimately busy. Treating
None as failure would reject the successful early and reuse cases. Falling
back to ordinary acquisition retains the refusal backoff. A shorter outer
timeout also conflates permit waits with refused dials. `before_acquire`
checks idle connections and `after_connect` runs after a successful dial,
so neither sees the failed dial. An extra direct connection or TCP probe
bypasses pool accounting and can race the actual transaction. Keep the
pinned vendor patch for now despite its source size and upgrade cost. An
upstream per-acquisition refusal policy would allow its removal. This review
used the preceding refusal runs as evidence. The pool fixtures exercise
healthy SQL separately and leave that production path unchanged.

## Mixed waiters under repeated pool saturation

The follow-up `374cb25fc` from frozen `3dc5b0997` passed focused
[MySQL](https://github.com/auenkr/temporal-rs/actions/runs/53083916098)
and [PostgreSQL](https://github.com/auenkr/temporal-rs/actions/runs/53084589717)
Actions. Use `migration_mysql_mixed_pool_starts_live_loss_heartbeat_inflight`
or `migration_postgres_mixed_pool_starts_live_loss_heartbeat_inflight`.

Each History implementation runs six waves of twelve private starts. The
fixture holds four real connections, observes twelve distinct outbound
request IDs and a blocked branch transaction, waits for three 400 ms
calls to expire, then explicitly cancels three more. All six remaining
calls must complete within their 6 s client budgets while only one slot
is released. The next wave reacquires all four slots. Timing percentiles
are descriptive only. The report uses nearest ranks on integer milliseconds
from client dispatch, including the deliberate hold and Frontend calls.

| Database | History | Long OK, n=36, p50/p95/max | DeadlineExceeded, n=18 | Canceled, n=18 |
| --- | --- | --- | --- | --- |
| MySQL 8.4 | Go | 422/443/444 | 400/400/400 | 400/400/400 |
| MySQL 8.4 | Rust | 447/488/503 | 400/400/400 | 400/400/400 |
| PostgreSQL 17.5 | Go | 437/476/476 | 400/400/400 | 400/400/400 |
| PostgreSQL 17.5 | Rust | 442/498/502 | 400/401/401 | 400/401/401 |

All 144 long calls succeeded. Across the four cases, stable-ID retry and
replay produced 288 distinct workflow IDs with one execution row each,
matching run IDs, next_event_id 4, expected start and scheduling events,
unchanged history prefixes and exact rereads after termination. Heartbeat
recovery, fresh work and a final simultaneous checkout of four connections
passed in every case. No persistent permit loss or duplicate was observed.
A client send does not establish that every call reached the pool. Go's
wait counter includes other traffic. Cancellation can leave a detached
write running. These finite waves do not establish FIFO ordering, indefinite
starvation freedom, or which attempt committed after an ambiguous outcome.

Separate refusal reruns at the same commit passed on
[MySQL](https://github.com/auenkr/temporal-rs/actions/runs/53085231321)
and [PostgreSQL](https://github.com/auenkr/temporal-rs/actions/runs/53086046436).
With 800/5000 ms budgets, MySQL Go took 503/530 ms and Rust 331/342 ms.
PostgreSQL Go took 492/506 ms and Rust 349/316 ms. All eight returned
Unavailable with live client contexts and four History calls each. No
production changes or changes to pool defaults were needed.

## Accepted TCP connection with a delayed SQL handshake

At `3cca5b3ec` from `26822d995`, focused [MySQL](https://github.com/auenkr/temporal-rs/actions/runs/53087151457)
and [PostgreSQL](https://github.com/auenkr/temporal-rs/actions/runs/53088297456)
passed. Use `migration_mysql_handshake_pool_starts_live_loss_heartbeat_inflight`
or `migration_postgres_handshake_pool_starts_live_loss_heartbeat_inflight`.

Only History's primary DB port points at an ephemeral IPv4 loopback
listener. The fixture checks the Actions host, port and database names.
SQL stays healthy. Before each start the controller holds four connections,
observes a waiting branch, then retires all four with Go driver.ErrBadConn
or SQLx PoolConnection::close. The listener accepts new TCP connections
and waits for restoration before opening the upstream and relaying bytes.
The test requires a witnessed accept with the RPC still pending. It then
resumes immediately, holds until the 800 ms deadline, or cancels explicitly
under a 5 s budget. Both ambiguous outcomes are retried after restoration
using the same workflow and request IDs.

| SQL | History | Resume OK ms | DeadlineExceeded ms | Retry OK ms | Canceled ms | Retry OK ms |
| --- | --- | --- | --- | --- | --- | --- |
| MySQL 8.4 | Go | 27 | 800 | 20 | 16 | 17 |
| MySQL 8.4 | Rust | 46 | 800 | 41 | 10 | 47 |
| PostgreSQL 17.5 | Go | 26 | 800 | 19 | 10 | 19 |
| PostgreSQL 17.5 | Rust | 38 | 800 | 50 | 10 | 53 |

All 12 IDs produced one execution row each with next_event_id 4. Replays
agreed on the run, the two-event prefix survived termination, and the
three-event history matched on reread. All four cases recovered heartbeat
progress, completed fresh work and checked out all four permits at once.
Timings include synchronization. Each cell is a single observation. A TCP
accept identifies History traffic, not a particular RPC. Background calls
can share the pool. This does not test partial authentication, packet loss,
or the eventual driver timeout on an indefinitely stalled connection.

Separate [MySQL refusal](https://github.com/auenkr/temporal-rs/actions/runs/53089131707)
and [PostgreSQL refusal](https://github.com/auenkr/temporal-rs/actions/runs/53090324467)
runs passed on the same commit. All eight calls returned Unavailable with
live contexts and four History invocations each. With 800/5000 ms budgets,
MySQL took 506/493 ms for Go and 323/348 ms for Rust. PostgreSQL took
483/517 ms for Go and 326/307 ms for Rust. No production change was needed.

## Transaction lock waits after connection acquisition

From frozen `8a222862f`, focused [MySQL 8.4](https://github.com/auenkr/temporal-rs/actions/runs/53091361841)
and [PostgreSQL 17.5](https://github.com/auenkr/temporal-rs/actions/runs/53092405322)
passed at `30bb03c3a`. Use `migration_mysql_lock_pool_starts_live_loss_heartbeat_inflight`
or `migration_postgres_lock_pool_starts_live_loss_heartbeat_inflight`.

The disposable database gets six dedicated rows in `eval_branch_lock`,
one per implementation and phase. An independent transaction takes a row
with SELECT FOR UPDATE. History-only build hooks update that row after
BEGIN in the new-branch transaction. The observer requires a matching
MySQL performance_schema record wait blocked by the holder connection or
a PostgreSQL UPDATE waiting on a lock with the holder in pg_blocking_pids.
The driver stops directing new transactions to that row before releasing
the holder with ROLLBACK. No Temporal table is altered. SQL remains live.

| SQL | History | Released while pending, OK ms | DeadlineExceeded ms | Retry OK ms | Canceled ms | Retry OK ms |
| --- | --- | --- | --- | --- | --- | --- |
| MySQL | Go | 52 | 800 | 4 | 35 | 4 |
| MySQL | Rust | 48 | 800 | 9 | 35 | 9 |
| PostgreSQL | Go | 46 | 800 | 4 | 35 | 4 |
| PostgreSQL | Rust | 52 | 800 | 6 | 45 | 9 |

All 12 waits were observed before release, expiry or cancellation. Each
fixture row showed one committed update, including after client expiry and
cancellation. The branch transaction can outlive the RPC. This counter
alone cannot identify which attempt created the execution because branch
append and execution creation can commit separately. Identical workflow and
request IDs on retry and replay yielded consistent run IDs. SQL found one
execution per workflow with next_event_id 4. Each history preserved its
start and scheduling events through termination and matched on reread.

All four heartbeat recoveries and fresh workflows succeeded. The final
checks acquired all four pool connections together and independently
relocked all fixture rows with FOR UPDATE NOWAIT. The fixture table was
then dropped. Single observations include synchronization overhead and do
not test deadlock victim selection or engine lock timeout policies. These
runs exposed no Rust discrepancy. Production settings remain unchanged.

## Native lock timeouts before the client deadline

From `f85e65c8c`, the focused Persistence runs at `0ff510016` passed on
[MySQL 8.4](https://github.com/auenkr/temporal-rs/actions/runs/53093854319)
and [PostgreSQL 17.5](https://github.com/auenkr/temporal-rs/actions/runs/53094660979).
Use `migration_mysql_native_lock_pool_starts_live_loss_heartbeat_inflight`
or `migration_postgres_native_lock_pool_starts_live_loss_heartbeat_inflight`.
Each runs pinned Go `6f1263af4e13f70502187053004d4680d582e043` History and
then Rust History with the same Go companions. The inherited phase names
resume, expire and cancel are three repetitions here. All use a six-second
RPC budget with client retries disabled.

The build overlay injects one blocked fixture UPDATE after opening each
new-branch transaction. The controller witnessed each wait in the engine.
MySQL sessions started at the global default, used a one-second InnoDB
lock wait and restored DEFAULT on that connection before rollback.
PostgreSQL used SET LOCAL lock_timeout of 750 ms. The drivers reported
1205 and 55P03 respectively on all attempts. The hook explicitly rolled
back before disarming the fault and returning the driver error. An
independent NOWAIT read locked a sentinel written earlier in that same
transaction and found zero touches while the original blocker remained.
This checks full rollback even when MySQL only undoes the failed statement.
It exercises the synthetic hook's rollback and the real error conversion
and retry path. It does not prove every production statement rolls back.

Go convertSQLError maps these non-context errors to Unavailable. Rust
Db::convert produces Other and convert_sql_error maps it to Unavailable.
The migration-frontend-probe artifact's sql-history-trace.log had 18 calls
per database, one successful initial History invocation per request and two
later stable-ID replays each. Recovery thus happened inside the initial
History invocation. No retry escaped to the client. MySQL client times were
1055–1057 ms for Go and 1068–1070 ms for Rust. PostgreSQL times were
801–807 ms and 810–812 ms respectively. These are observations only.

All twelve starts retained one run per workflow, matching histories and
next_event_id 4 after termination. Each audit independently reacquired the
blocked rows with NOWAIT at zero touches and held all four pool slots with
default timeout settings. Heartbeat recovery and fresh workflows passed
for both implementations on both engines. No production change indicated.
