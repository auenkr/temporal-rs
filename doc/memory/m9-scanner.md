# Scanner of the system worker (M9)

Port of `go/service/worker/scanner`. Initial branch `t3/claude-m9-system-scanner`. The M4 follow-up is on `wip/m4-scanner-recovery` from `04aa85f7`.

## Status

| Part of the Go scanner | Rust |
|---|---|
| Task queues (`temporal-sys-tq-scanner`), only with an SQL store | done, see "Evidence" |
| History, executions (not for SQL), build IDs, schedule invariants | missing |
| Start by the worker service | missing, see "Registration" |

## Files

- `rust/crates/temporal-worker/src/scanner.rs`: workflow, start request with retries, worker limits
- `rust/crates/temporal-worker/src/scanner/taskqueue.rs`: the activity
- `rust/crates/temporal-worker/examples/scanner.rs`: worker, `--start`, `--replay` for the eval. It only accepts
  namespaces that start with `evals-`. The start goes through the client of the official SDK.
- `evals/worker/testdata/scanner{,_taskqueue,_test}.go`, `evals/config/scanner.yaml`, `.github/workflows/scanner.yml`

## What a scan does (from the Go source)

- It lists all queues of the classic tables in pages of 32, not those for fairness, and works on 32 at a time.
- It reads batches of 16 tasks of the main subqueue. One task in a batch that has not expired keeps the whole batch.
  A task without an expiry time never expires.
- After 256 tasks a queue waits until the others had their turn.
- A queue without tasks is deleted if its metadata is 48 hours old, it has no `exclusive_worker_assignment`, and its
  name does not start with `temporal-sys-tl-scanner`. The delete has the range ID from the list as its condition, so a
  queue that matching took over since then stays.
- Go does not look at the other subqueues: tasks there stay in the table when their queue is deleted. Rust does the same.
- List, read and task deletes are repeated for ever. The delete of a queue is only repeated for `ResourceExhausted`;
  otherwise the next scan does it.

## Differences from Go

- The activity ends as soon as the scan does. Go looks every 10 seconds, and for the rest of the queues every minute.
- When cancelled, Go's driver cancels the statement in the database. In Rust the call is dropped, and the database may
  still finish a statement that it has begun. That is safe: every delete is right by itself, whoever waits for it.
- Rust learns of cancellation through heartbeat responses. The dedicated scanner worker now caps throttling at one second. The shared runtime still lacks Go's worker control queue.

## Registration (for M3)

- Own queue `temporal-sys-tq-scanner-taskqueue-0` in `temporal-system`; never on a shared queue. Go registers the
  history and executions scanners on this queue too, but starts only the task queue scanner there.
- Conditions: the default store is SQL, and `scanner::is_enabled` (`worker.taskQueueScannerEnabled`).
- `register_workflow`, `register_activities` with the classic `TaskManager`,
  `run_activities_as(scanner::activity_caller())`, `scanner::worker_config` with identity `temporal-system@<host>`.
- Run `scanner::start_with_retry` in the background with the frontend; the token ends it when the server stops.
- Until then nothing in the server uses this module.

## Evidence

[Scanner run](https://github.com/auenkr/temporal-rs/actions/runs/51727812702) and
[CI](https://github.com/auenkr/temporal-rs/actions/runs/51727811435) on `8ac73cbd`, all jobs green:

- `scan`: Go and Rust each delete 648 tasks and 74 queues, and keep the same live tasks, range IDs and queues (in use,
  not expired, assigned, reserved name). 84 fixtures: three pages and two queues over 256 tasks. Same history.
- `start`: the same started event, and each side accepts the workflow that the other one started.
- `cancel`: same history. Go left 48 of 48 tasks and Rust 32, the one batch that the database had begun.
- `handoff-go-rust`, `handoff-rust-go`: a worker stops during a delete, the other side finishes with attempt 2.
- The histories of `scan`, `cancel` and both handoffs replay in Go and in Rust.
- 9 unit tests, also for a queue whose range ID changes after it was listed.

[Worker compatibility](https://github.com/auenkr/temporal-rs/actions/runs/51732970962) is green on `d48d2bea`, which has
the same Rust code. On `8ac73cbd` it failed with a query deadline in `TestScheduleTakeover/deployment-parent`, before the
retry of such queries on main was merged.

Global startup and cron-triggered execution are owned by M3 and tested separately from the isolated scanner.

## Learned

- A Go `config.SQL` made by hand needs `TaskScanPartitions: 1`. With 0, `ListTaskQueue` returns empty pages for ever.
- Go sends an empty `header` with the start request and with every activity. `temporal-workflow` now does so for all
  activities. Child workflows, signals and continue-as-new are not compared yet.
- Postgres has 100 connections. Pools of 40 per side made Rust wait 30 seconds for one.

## Next

Registration by M3, then history scanner, build ID scavenger, schedule invariants and executions scanner.

## Integration

M3 owns `global.rs` and `services/worker.rs`. When merging `worker/m3-global-registration`, keep its DLQ, parent-close
and `TestGlobalWorkerCLI` steps in `worker-compat.yml`; the scanner has its own workflow file.

## Cancellation and SQL recovery follow-up

[Instrumented baseline](https://github.com/auenkr/temporal-rs/actions/runs/51736745300) on
`0833bf9d` measured workflow close separately from the stopped metric while a delete was blocked.
Go closed in 19 ms and stopped in 220 ms. Rust closed in 15 ms but took 59.85 s to stop.
The scanner called heartbeat every ten seconds. The runtime throttled those calls to the
smaller of 80% of the five-minute heartbeat timeout and 60 seconds.

The dedicated scanner now records and sends a heartbeat once a second while work is pending.
Other worker configurations keep the SDK default cap of 60 seconds. The scheduled heartbeat
timeout remains five minutes for compatibility and crash detection. Shorter cancellation latency
costs up to one RPC per second per running scanner activity. There is no polling while idle.

[Scanner comparisons](https://github.com/auenkr/temporal-rs/actions/runs/51738000162) on
`93b2f461` measured the following single trials. Metrics are sampled every 100 ms.
The Go eval shortens its scanner driver sleep to 200 ms, so these are fixture timings.

| Store | Go stop | Rust stop | Go tasks left | Rust tasks left |
|---|---:|---:|---:|---:|
| PostgreSQL 17.5 | 217 ms | 886 ms | 48 | 32 |
| MySQL 8.4 | 217 ms | 1.02 s | 32 | 32 |

The lock holds the first of three batches. Either 48 or 32 remaining tasks is safe because
the database may finish the one delete already in flight. No further batch may start.
Each Actions job uses a disposable loopback database named `temporal_scanner_eval`.
Keep the `evals-` namespace guard. MySQL runs the cluster, task store and visibility store
on MySQL. A read-committed locking read and Performance Schema lock waits replace the
PostgreSQL row lock and pg_stat_activity probe.

All 15 jobs passed, including 10 unit tests and seven comparisons per SQL store.
Both stores matched on 648 task and 74 queue deletions, start, cancellation,
graceful handoffs and hard crashes. The crash cases use a separate Go test process
or Rust worker and require SIGKILL while the database reports a blocked delete.
In all four cases the replacement worker finished after 5m11s. History identified
the replacement on attempt two and recorded TIMEOUT_TYPE_HEARTBEAT for the first
attempt. Both SDK replayers accepted each completed history. The timeout and retry
delay use the production values. No global registration or cron code changed.

## Server integration and restart recovery

Recovery head `93b2f461` also passed CI 51737512276 and Worker 51739856496.
Branch `wip/m4-scanner-integration` combines its documented tip `976da0dc`
with M3 registration `165f4008`. Scanner 51744357002 passed all 17 jobs on
`524482a3db46cfed57e9890fde735ba256fc6e1b`. The two server jobs run the
real Rust Worker with Go Frontend, Matching and History. Before starting it,
the test checks the disposable database name and loopback address. The test
uses one-shot workflows on the server scanner queue while the automatic
12-hour cron retains its own ID. It blocks a delete, observes two distinct
pending activity heartbeat timestamps from the expected PID, interrupts the
worker and checks the replacement executable, identity and persisted result.

| Store and job | Heartbeat gaps (TERM / KILL) | SIGTERM exit | Recovery after TERM / KILL |
| --- | --- | --- | --- |
| PostgreSQL 159962424531 | 1.006 / 1.005 s | 30 ms | 10.40 s / 310.32 s |
| MySQL 159962424732 | 1.004 / 1.006 s | 16 ms | 10.11 s / 310.09 s |

Both stores removed all 48 stale tasks and the queue on attempt two in
each case. SIGTERM reported a retryable activity cancellation. SIGKILL
left the production five-minute heartbeat timeout to expire before retry.
The original cron run survived both restarts. The one-second setting
controls heartbeat delivery and cancellation latency, not crash detection.

Worker 51744360572 job 159963323712 verified zero scanner workflow/activity
owners when disabled and one of each when enabled. PID 26036 started the
12-hour schedule. A separate three-second cron ran twice with linked
successors and Go and Rust replay. DLQ and parent-close checks passed.
GlobalWorker::options selects scanner::worker_config only for the scanner
queue. The scanner unit test checks the ordinary WorkerConfig default of
60 seconds. The live timing probe measures only scanner activities.

CI 51744179211 passed on the same revision, including the individual and
combined Rust service comparisons against Go in job 159964283326.

## History scanner, guarded orphan cleanup

Branch `wip/m4-history-scanner` preserves `954813fe` and follows Go
`6f1263af4e13f70502187053004d4680d582e043`, service/worker/scanner/workflow.go
and history/scavenger.go. The dedicated queue is
`temporal-sys-history-scanner-taskqueue-0`. M3 owns server registration.
Keep this scanner unregistered in production. The Rust entry points are
`scanner::history::register_workflow` and `register_activities`. They share
the task queue scanner's activity timeouts and retry policy. Go's History
start options omit the five-day workflow run timeout used by the task
queue scanner. Do not reuse the task queue scanner start request unchanged.

The activity scans pages of 100. Fork age is checked before parsing cleanup
info. Split on the first and last colon because workflow IDs can contain
colons. A successful lookup retains the branch. Only typed NotFound or
NamespaceNotFound permits a delete using the encoded branch and the shard
derived from namespace ID and workflow ID. A failed delete counts as an
error. The success counter includes retained mutable states. It is not a
count of deleted branches. The page loader returns accumulated progress
on a listing error like Go. Heartbeat details carry PascalCase JSON fields
and a base64 page token, with null for the final nil token.

The Actions scanner workflow supports `history_only=true`. It uses the
isolated loopback scanner database for the Temporal cluster. The actual
branch inventories and mutable-state responses are process-local fixtures
on both sides, with no access to persisted history through the scanner
adapter. The pinned Go workflow runs with the Rust activity and the Rust
workflow runs with the pinned Go activity. Explicit poller roles and
history identities establish who did the work. Both replayers check each
history. The retry case injects a Go SDK failure after recording a typed
Go heartbeat with token bytes ff 01 and seven successes. Only three
records remain. Rust must complete attempt two with nine successes on
page two, so restarting at the beginning cannot pass.

This slice uses serial inspection and an injected Branches interface.
It does not cover the production persistence and History clients, the
Go ten-worker pool and QPS limiter, live cron startup, or experimental
retention verification through Admin. A page token identifies the next
page before every item on the current page has finished, as in Go.
The retry fixture exercises a completed page boundary only.

Actions 51754302307 passed all 19 jobs at `472367b3`. PostgreSQL job
159994216600 and MySQL job 159994216905 each matched on five successes,
three errors and one skip across two pages. Delete attempts targeted
shards 2 and 4. Both inventories retained blocked, closed, invalid, live,
transient and young. The failed delete, malformed metadata and unavailable
lookup accounted for the three errors. Rust resumed the synthetic Go
checkpoint in 10.25 seconds and 10.12 seconds respectively. Both replay
engines passed. All previous task queue scanner comparisons also passed.

CI 51753809363 passed including Go baseline and service swaps at
`d77a1574`. The only subsequent code change in `472367b3` strengthened
the Go retry fixture from one prior success to seven. The full scanner
matrix above exercised that change.

## History inventory on PostgreSQL and MySQL

Branch `wip/m4-history-store` preserves `4b300703`. Tested revision
`749746964cae903bd3feb979675ee78ddbf623fd` adds PersistentBranches.
It delegates listing and deletion to ExecutionManager. DescribeMutableState
uses the workflow archetype, propagates caller headers and preserves typed
service errors. The Go eval connection also converts gRPC status to Temporal
service errors. Raw status errors would miss the Go scavenger's type switch.

Actions 51760468084 passed the focused `history_store_only=true` run.
Jobs 160014245838 (PostgreSQL) and 160014245828 (MySQL) each ran the Go
workflow with the pinned Go activity and then the Rust activity, once
from the beginning and once from a saved cursor. Go and Rust replayed
each history. The comparison verifies activity identity, attempt, result
payload, final cursor and normalized events.

Use the dedicated `temporal_history_inventory_eval` schema, separate from
the loopback cluster's `temporal_scanner_eval`. Never point the scanner
at an existing deployment. The fixture checks the connected database name
and requires both history tables to start empty. It writes synthetic branch
metadata and node rows using the real SQL schema. The running and terminated
workflow IDs and run IDs come from the live Go cluster. Both activities
call its real History service on loopback port 7234. The fixture checks
both execution statuses after the scan. These nodes exercise deletion,
not event decoding or replay of the synthetic node data.

All eight trials visited two pages and returned four successes, two errors,
101 skips and no remaining cursor. Only the two old orphans on shards
2 and 3 disappeared. The exact 105 expected branch IDs remained in both
history_tree and history_node. This includes the running and terminated
executions, young records, malformed cleanup info and an invalid namespace
that fails mutable-state lookup. A valid mutable state counts as success.

For recovery a Go SDK activity records a real Go persistence cursor after
100 young rows and returns an injected retryable error. Once History
persists the checkpoint, the harness changes one visited row so a restart
from scratch would produce a third error. Go and Rust both finished on
attempt two in about 10 seconds. This tests Go cursor consumption and
page-boundary recovery. It does not simulate process death mid-page or
prove reverse handoff of a Rust-generated heartbeat.

The adapter is only wired in the guarded example. Production registration,
the experimental Admin retention path, and changes to shared Worker startup
remain out of scope. The scan is still serial without the Go pool and QPS
limiter. Coordinate with M3 before adding any global polling.

Full scanner 51761526122 passed all 21 jobs on the same revision,
including repeat SQL trials, both in-memory History handoffs and all
previous task queue scanner scenarios. CI 51760354703 passed including
the Go baseline and service comparisons in job 160016948419.

## History scanner crash recovery and cursor ownership

Branch `wip/m4-history-crash` preserves `335aa253`. The pinned Go
history scavenger sets CurrentPage and NextPageToken in getPaginationFn
when it fetches a page. Its loader heartbeats before filtering the first
row, while deletes run in parallel. A persisted SQL cursor can therefore
point past work that has not committed. The original Rust implementation
also copied the fetched cursor into heartbeats before processing the page.

Rust now sends the counters and cursor of the last fully completed page
while processing the next one. A nonterminal SQL page has exactly 100
rows. If a saved SQL cursor covers more records than the sum of success,
error and skip counts, Rust discards that checkpoint and scans the remaining
inventory from the beginning. This can revisit retained rows. Deletes
already committed are no longer in the inventory. Counts describe the
recovery scan, not a cumulative count of deletes across attempts. Short
pages with continuation tokens are valid for other inventory adapters,
so the SQL check is restricted to stores declaring full pages.

Use the scanner workflow input `history_crash_only=true` for six SIGKILL
trials. Each job seeds 205 isolated history_tree and history_node rows
and holds the second orphan's node lock. Before killing a process the test
requires the first orphan's delete to have committed, a database lock wait
on the second delete, and a persisted first-page token equal to the one
read by Go. It verifies SIGKILL and the rolled-back tree row before
starting the replacement. The server's five-minute heartbeat timeout
and retry policy remain intact. The final attempt must identify the
replacement, report TIMEOUT_TYPE_HEARTBEAT and pass both replayers.

The first MySQL fixture in 51766736702 blocked both deletes before the
first commit. Keep the lock on the full primary key and separate the
target rows. InnoDB range deletes can lock the next key. The revised
fixture places the interrupted delete at row 50 of the target page.

Actions 51769856981 passed all 27 jobs at `9c7b07e8`. CI 51766606380
passed on `8a5cb447` before the fixture-only lock adjustment. Both
versions contain the same Rust implementation. The full matrix exercised
the adjusted fixture. Job IDs and survivors per table follow.

| Issuer → replacement | PostgreSQL | MySQL | Survivors | Success / error / skip |
| --- | --- | --- | ---: | --- |
| Go → Go | 160044362094 | 160044362258 | 204 | 2 / 2 / 101 |
| Go → Rust | 160044362063 | 160044362373 | 203 | 3 / 2 / 199 |
| Rust → Go | 160044361995 | 160044362439 | 203 | 3 / 2 / 199 |

The Go-only case explicitly characterizes a defect in the pinned baseline.
Its first heartbeat advertises page one with zero completed rows. After
the crash on page one, Go skips the blocked orphan until a future scan.
Rust detects the incomplete Go checkpoint and revisits the page. For
Rust → Go the crash occurs on page two, with 100 skips and the completed
first page's cursor already persisted. Changing a row behind that cursor
to malformed metadata would expose a restart from scratch. Go resumed
without revisiting that row. Both cross-language paths removed both
orphans and retained all other rows in both tables. Each replacement
finished on attempt two after about 311 seconds. Both SDK replayers
accepted all six histories. No pinned Go or production registration
changes were made. Experimental retention deletion remains off.

## Guarded History server registration

Branch `wip/m4-history-server` preserves `7991c044`. Tested revision
`2abddcc0d568c28b12bdd172a545a8177000bfc7` adds a dedicated History
queue to the isolated global Worker. M3 confirmed the registration scope.
The production system namespace remains excluded. Server startup needs
the worker-batch feature, TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE naming
an evals- namespace, TEMPORAL_WORKER_HISTORY_SCANNER_EVAL=1 and
worker.historyScannerEnabled. Ordinary startup has no History scanner.

With the opt-in, the server requires the loopback PostgreSQL or MySQL
cluster database temporal_scanner_eval, a positive scanner QPS and
worker.historyScannerVerifyRetention=false. It constructs a separate
SQL execution store for temporal_history_inventory_eval. The activity
calls the cluster's History client. No Admin deletion path is registered.
Use evals/config/history-scanner.yaml only for the disposable tests.
The task queue scanner opt-in is independent. Both startup loops are
cancelled and joined before the global queue workers drain.

History uses its own Go workflow ID, type, task queue and 12-hour cron
with zero workflow run timeout. A separate one-shot workflow exercises
the same registry immediately without waiting for a scheduled tick.
The tests verify the automatic cron's identity and start attributes and
that its run ID survives shutdown. They do not wait for a 12-hour tick.

The scanner samples worker.scannerPersistenceMaxQPS at activity start.
DynamicRateLimiter::outgoing supplies the same one-second burst as Go.
One token is spent per branch before age or metadata filtering. Waiting
is cancellable. Inspection remains serial. This bound is per attempt,
not a cluster-wide limit, and counts branches rather than SQL statements.

Actions 51781346304 passed all seven focused jobs on this revision.
Select history_server_only=true to repeat. With the default opt-in
absent, an active global worker had no scanner cron and zero workflow
and activity poller identities. With opt-in, DescribeTaskQueue showed
one PID-bound identity for each kind before and after the scan, and no
owners in temporal-system. This checks one process and queue topology,
not multi-host leader election.

| Store | Disabled job | Startup job | SIGTERM handoff job |
| --- | --- | --- | --- |
| PostgreSQL | 160081308342 | 160081308074 | 160081308371 |
| MySQL | 160081308396 | 160081308376 | 160081308361 |

At 20 QPS, 107 rows require 87 additional tokens after the initial burst,
or 4.35 seconds. Rust took 4.36–4.37 seconds. In separate handoffs,
SIGTERM interrupted an active Rust scan in 16–22 ms. The pinned Go
workflow and activity worker took over after shutdown. Attempt two took
4.36 seconds of activity time after the retry delay. Both paths returned
four successes, two errors, 101 skips and two pages, retained the exact
105 expected tree and node rows and passed both history replayers.

Full scanner 51784587388 (33 jobs), Worker compatibility 51782274562
and CI 51781033607 passed on `2abddcc0`. Use the hardened descendant
`9f7a26a3500228cf92aa16bc41e3165ccbe853ed` for integration. M3 owns
the separate task queue scanner guard. History allows only the narrower
temporal_scanner_eval cluster database, TCP on exactly 127.0.0.1 and
a nonzero port, with no connection attributes. The PostgreSQL connector
trims keys and applies host and port attributes after parsing connectAddr.
Rejecting all overrides before opening the inventory avoids bypassing
the loopback check. The configured inventory name cannot be supplied
by environment or by a scanner workflow.

Focused 51791676420 passed all seven jobs on the hardened revision.
Unit job 160114256181 verified rejection of target overrides, Unix
sockets, alternate addresses, zero port and the normal temporal database.
Both SQL clusters repeated the disabled, startup and shutdown checks.
Rust scanned in 4.36–4.37 seconds, SIGTERM took 19–22 ms and the Go
replacement scanned in 4.36 seconds. The full 33-job run and Worker
compatibility predate only the guard changes and offline guard test.

CI 51787513615 passed on the hardened revision, including the Go baseline
and service swap comparisons in job 160109461036.

### Combined global Worker startup on 5af354db

Integration 5e7f0461 on wip/m4-scanner-combined merges 1af75e43
(including 9f7a26a3) into 5af354db. Keep the async inventory setup in
build_global so batch startup and namespace replication remain independent.
Neither scanner registers without its own eval opt-in and dynamic switch.
Both require postgres12 or mysql8 over TCP at 127.0.0.1 with a nonzero
port and no connection attributes. Task queues accept temporal_scanner_eval
and temporal_global_scanner_eval. History explicitly rejects the latter,
requires temporal_scanner_eval and opens temporal_history_inventory_eval
separately. Retention verification must be off and QPS positive.

Actions 51795300062 passed 33/33 on that merge. Job 160125820492 ran all
four task queue guard tests and the History guard test including the new
cross-check of temporal_global_scanner_eval. Both PostgreSQL and MySQL
passed disabled and enabled History startup, shutdown, SQL crash recovery,
Go/Rust handoffs, cancellation and task queue server comparisons. Worker
compatibility 51795303606 and CI 51795306635 passed on the same commit.
These results cover disposable fixtures only. Production activation stays off.

### Execution scanner, read-only mutable state checks

Branch wip/m4-execution-read, code 6452604a based on 50adadf7. At Go pin
6f1263af4e13f70502187053004d4680d582e043 the executions task pages with
ListConcreteExecutions, but common/persistence/sql/execution.go returns
Unimplemented. Rust SQL returns the same error. Assert this on both stores
before claiming SQL coverage. Do not register a SQL execution scanner on
this basis. In particular, the Go task's handleFailures can call Admin
DeleteWorkflowExecution. The overlay calls only NewMutableStateValidator
and Validate, exposes private failure tags and never invokes that task.

Actions scanner.yml with execution_only=true passed 51804693533 on
PostgreSQL (160155716376), MySQL (160155715990) and scanner unit and
server guards (160155716276). The eval starts eight unique single-run
workflows in a fresh evals namespace on temporal_scanner_eval, terminating
four as fixture setup. The harness pages the namespace by workflow ID
in groups of 3, 3 and 2 and checks every run ID against the start result.
This cursor is valid only for these unique IDs. Each reader loads the
full key via its own execution manager. All injected defects stay in
memory. Rust starts a fresh process per read. The harness discards the
first result of page two, rereads from the previous completed boundary
and compares the result across the restart. Both stores passed Go-only,
Rust-only, Go/Rust/Go and Rust/Go/Rust. These are reader handoffs with a
simulated interrupted page. Native SQL scanner tokens, durable workflow
recovery, history event traversal and repair remain outside this check.

The healthy open and closed states had no failures. Zero and last+1
failed for activity, timer, child, request cancellation and signal IDs,
while 1 and last passed. Empty current history skipped validation. Invalid
history index and missing closed update time gave distinct errors. With
24h retention plus a 2h buffer the 48h state reported only retention,
whereas the 25h state still reported the injected signal failure. The
Rust validator accepts a namespace retention lookup and clock from its
caller. No global registration, dynamic defaults or SQL guards changed.

The expanded scanner matrix 51805485719 passed 35/35, including the
existing task queue and History cases. CI 51804633341 passed on the same
6452604a revision, including service swaps and isolated Worker controls.
