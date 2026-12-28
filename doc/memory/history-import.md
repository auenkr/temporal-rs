# History import: new executions

Actions `52041688851`, code `3ebe9d459` on `t3/codex-history-v1-cursors`:
all four Go→Go, Go→Rust, Rust→Go, Rust→Rust jobs passed on disposable
PostgreSQL with Go Frontend, Matching and Worker. The preceding V1 cursor
trial is `52038428661` on `de49b08ab` (see `history-archival-filters.md`).

The `History import` workflow overlays `TestHistoryImport` onto the Go
harness, uses the same global-mode template for each peer, and checks the
direct History peer at `127.0.0.1:7234`. It exports a started then terminated
run, imports to new workflow and run IDs, and checks the following:

- Empty import without token: exact `InvalidArgument` and message.
- Stage one writes one history node but no execution. Restart History and
  pass the original token unchanged. Stage two leaves two nodes and still
  no execution. Both tokens decode as Go JSON with base64 protobuf state,
  DB record version 1, no existing execution, next event IDs 3 and 4.
- An empty batch list with token commits one execution and no extra nodes,
  with `events_applied=false` and no outgoing token. Restart back to the
  initial implementation and verify raw V1 node IDs and both blobs exactly.

`52039627351` exposed a cold-resume error: restoring the mutable state did
not populate the transaction's namespace lookup. Supply the resolved
namespace before applying events or refreshing tasks, including on resume.

That first trial covered only fresh single-branch imports.

## Existing executions and conflicts

Actions `52044765166` passed Go→Go, Go→Rust, Rust→Go and Rust→Rust at
`82fcadfd830baca417a3ece8ded3e64f760f3fc7` on `t3/codex-history-import-existing`.

Pinned Go control `52043180045` established the behavior for a closed run
with a shared prefix through event 2 at version 1. The follow-up uses the
same `TestHistoryImport` overlay and disposable PostgreSQL topology. Only
History changes; each swap starts a new process, even for same-language pairs.

- An existing-run stage returns `ExistsInDB`, the original DB record version
  and history size. A duplicate returns a token with `events_applied=false`.
  A gap at event 4 returns `Aborted` with `Resend events due to out of order
  delivery`. Neither changes the execution or inserts another node.
- New branches replay the shared prefix and persist only the new terminal
  node. The execution record version, next ID, last write version and hashes
  of both execution blobs stay unchanged until commit on the replacement.
- Import terminal versions 21, 11, 31 in order. Equal tips skip the write;
  losing tips add a history to the database snapshot without switching;
  winning tips refresh tasks and replace the current snapshot. A winner
  requires the same base record version, prior histories and current run.
- Restart again after each commit. Check V1 default selection and explicitly
  read every earlier version, comparing the decoded terminal event with the
  source except for its version. SQL `(record version, next ID, last write)`
  progresses `(3,4,21)`, `(4,4,21)`, `(5,4,31)` with five nodes at the end.
  Replay version 11 after 31 wins to exercise duplicate lookup off current.

Limits of that trial: no competing run IDs, concurrent stale-writer recovery, open-run
dispatch, divergent continuation tokens, arbitrary CHASM trees, mixed-version
batches or other persistence backends. Rust propagates set-write failures;
pinned Go logs them in the losing-branch path. No failure injection here.

## Competing closed runs and stale writers

Actions `52047435066` passed Go→Go, Go→Rust, Rust→Go and Rust→Rust on
`a711d97c867056b27c60c88d7d575cbcdf7bccc2` with only History replaced.
The final interleaving stages 91 and 101 together and commits 101 first.
The late 91 merges into the latest snapshot without moving current. After
restart the primary has 12 SQL nodes, record version 11, next ID 4 and
last write 101. V1 reads verify the terminal protobuf of every published
primary branch and the selected histories of both competing executions.

Pinned Go control `52046226177` on `t3/codex-history-import-races` used two
outstanding tokens from record version 5. Commit 41 first. Committing 51
with the old token returns `Unavailable` both immediately and after restart:
`lockAndCheckExecution failed. DBRecordVersion expected: 5, actually 6.`
Rust passes the original version to persistence for the atomic comparison.
Restage from the new base to publish 51. The failed attempt's staged node
remains in SQL; it is not an additional published version history.

For different run IDs under one workflow, compare (close version, last
running clock). Rust locks the two runs in key order and rechecks ownership.
Create 11 bypasses current; retry succeeds without another write. Create
71 takes current; retry returns `AlreadyExists` / `duplicate task, completing it`.
Updating the original run to 61 must not move current; 81 takes it back.
Follow V1 pagination across the shared prefix before asserting batch counts.

These are deterministic interleavings of outstanding writers, not a load
test. Competing running executions requiring suppression or reapplication
remain unsupported. The exact stale error text is PostgreSQL-specific.

## Competing running imports

Actions `52055137591` passed Go→Go, Go→Rust, Rust→Go and Rust→Rust at
`860cb93349d0a409e40168b0e3b64d2e65bf46de`, including formatting.
Only History changes; Go Frontend, Matching and Worker stay up. The
direct 7234 fixture checks SQL ownership and candidate node counts before
or after swap, execution hashes across replay, and decoded V1 events
for both candidate and prior owner after restart.

Pinned Go control `52048732895` on `t3/codex-history-import-running`
uses a separate workflow ID with no poller. Import just the first batch
(start and workflow task scheduled) for an open run or both source batches
for a terminated one. Every candidate has a new run ID. Both the execution
and the import token survive replacement of the History process.

- An equal version and running clock loses. An open loser whose version
  belongs to the local cluster is terminated, not parked as a zombie.
  The termination is event 3 at the *loser's* version, identity
  `history-service`, reason `Terminate Workflow Due To Version Conflict.`
  and a JSON string payload naming the winner's version.
- Open 1, tied open 1, open 11, closed 1, closed 21, open 1, open 31
  select owners 1, 1, 11, 11, 21, 21, 31. Replacing a running owner
  writes its termination and the incoming snapshot in one update.
  A closed loser retains the source terminal event without another close.
- Replaying the create token after restart returns `AlreadyExists` /
  `duplicate task, completing it` for the owner and OK for a loser.
  This tests pending, not started, workflow tasks. Remote-cluster zombie
  suppression, buffered events and started-task failover are not verified.

## Started workflow tasks and buffered signals

[Actions run 52057502454](https://github.com/auenkr/temporal-rs/actions/runs/52057502454)
passed Go→Go, Go→Rust, Rust→Go and Rust→Rust on
`c7008981b70f7d501489059a7cfa64e4b93de771` with Go pinned at
`6f1263af4e13f70502187053004d4680d582e043`. The first History stages
and replays, the second commits. Frontend, Matching and Worker stay Go.

The follow-up fixture polls a real task through Go Frontend and Matching
and imports its two batches (nodes 1 and 3) into distinct runs of one
workflow. Use a fresh History connection for signaling after the swap.
Frontend can briefly retain a connection to the stopped History process.
Source creation retries Unavailable with the same request ID. The import
replays use a single direct RPC each.

* Open version 1 owns the workflow. One signal is persisted in PostgreSQL
  buffered_events while the started task remains open. A tied version 1
  loses without changing the owner's buffer. Its node 4 contains task
  failure (scheduled ID 2, started ID 3, FAILOVER_CLOSE_COMMAND) followed
  by conflict termination at event 5.
* Version 11 takes ownership. The displaced version 1 gets the same task
  failure, the original signal at event 5 and termination at 6, all in
  node 4 at version 1. The signal retains its buffered timestamp and
  request ID. The SQL buffer is empty after suppression.
* The replaying History implementation determines physical row count.
  Go leaves four history_node rows for the tied loser after retry. Rust
  returns OK early with three. Both expose nodes 1, 3 and 4. Compare
  decoded events separately from SQL counts. The fixture checks generated
  task IDs and timestamps for validity, compares the entire imported
  prefix and uses the saved signal protobuf for the flush comparison.
  The cold replay must leave the execution row hash and version unchanged.

This covers local active versions, one buffered signal and competing new
runs. It does not cover remote zombie suppression, multiple buffered
events or a fork of the same run with buffered events.

## Multiple signals and a fork of the buffered run

[Actions run 52059900688](https://github.com/auenkr/temporal-rs/actions/runs/52059900688)
passed all four History combinations on `9ded757d39bbc807cc736267fe65eb76875ec15b`
with the same pinned Go peers as above.

The follow-up on `t3/history-import-buffered-forks` extends both cases
with three distinct signal RPCs. Decode the SQL buffer in row ID order,
then compare every signal including its original timestamp and request ID.
Only its event ID and task ID get assigned during the flush.

* A losing sibling leaves the incumbent buffer byte-for-byte intact. A
  winning sibling fails the incumbent task at 4, flushes signals at 5–7
  in order, then terminates at 8. The new owner remains at version 11.
* Cold replay of the tied loser **does affect raw reads** on Go. Node 4
  is read from the extra transaction. Both failure and termination have
  new task IDs and timestamps. Their event IDs, versions, types and full
  attributes still match. Rust returns early and preserves the original
  bytes. Neither replay changes the execution hash or owner. After a
  higher-version takeover the loser still returns its post-replay bytes.
* For the same run, Go's `MutableStateInitializerImpl` flushes before
  capturing DBRecordVersion and DBHistorySize for the first token.
  Rust now persists an active update under the run lock and reloads the
  row before building the token. This is a durable staging side effect.
  Version 1 remains current, with task failure 4, signals 5–7 and a new
  scheduled task 8. The staged fork shares events 1–2 and terminates at
  event 3 version 11. Commit and cold retry both expose the winning
  history and preserve the old version-specific nodes 3 and 4, including
  the exact bytes of the flushed batch. The SQL buffer stays empty.

Coverage is for active local versions and ordinary started tasks. Remote
failover, transient tasks, mixed buffered event types and concurrent
changes between fork staging and commit remain untested here.

## Repeated loser replay, raw cursors and passive delivery

[Actions run 52068706775](https://github.com/auenkr/temporal-rs/actions/runs/52068706775)
passed all four combinations at `a150c87e94c5dfc8760b67a8538a7c9b76486b2a`
with Go `6f1263af4e13f70502187053004d4680d582e043`. The first History
implementation stages and performs both cold retries. The second commits,
issues the initial cursor and also runs as the separate passive receiver.

* Go→Go adds one node 4 transaction on each retry (3, 4, 5 total rows).
  Each time, both events get different positive task IDs and valid new
  timestamps. Rust replay keeps three rows and identical bytes. Preserve
  the complete failure and termination attribute checks, exact versions,
  event IDs, prefix bytes, version history including branch token, and
  unchanged execution row. Never synthesize replacement IDs or times.
* Save a V2 page-size-one cursor after nodes 1 and 3, before replay.
  Resuming the same token after either retry and after version 11 takes
  ownership returns the current V1 node 4 exactly once. Drain even empty
  continuation pages. The cursor does not pin the old transaction's bytes.
* Deliver the original prefix and close to a fresh passive namespace via
  ReplicateEventsV2, then deliver each replayed close without rewriting
  events. Go and Rust retain the first close bytes, branch, execution hash,
  owner, empty buffer and three SQL history rows. The passive database
  contains only the tied run, so its owner differs from the source owner.

No interoperability failure was observed in these paths. Raw bytes still
differ for consumers comparing separate Go reads. This test covers direct
redelivery, not automatic stream publication, ACKs, reverse pagination or
a consumer that receives only the regenerated close first.

## Reverse pagination of a repeatedly imported loser

[Actions run 52071182907](https://github.com/auenkr/temporal-rs/actions/runs/52071182907)
passed all four History combinations at `6cb659018d53e9ec3620b9501ff516f59f63ae78`.

Use the explicit losing run ID with `GetWorkflowExecutionHistoryReverse`.
Decode the three original committed batches **before** either retry.
Forward raw reads can pick a newer transaction for node 4, so using a
fresh forward read as the reverse oracle would compare different events.
Reverse traversal follows the execution's committed transaction chain.

With maximum page size 1 the first reverse page includes both events 5
and 4. Save that cursor before retry and another after the second cold
retry. Check the full traversal and the saved suffixes through version 11
takeover, both on the committing History and after swapping back. In the
Go→Rust case Rust reads five physical rows, including three transactions
for node 4. The logical traversal is exactly 5, 4, 3, 2, 1 and the saved
suffix is 3, 2, 1. Compare entire event protos including the original
task IDs and timestamps. Require termination and reject extra events.
This fixture exercises direct History RPCs for an explicit PostgreSQL run.

## Reverse pagination with an omitted run ID

[Pinned Go control](https://github.com/auenkr/temporal-rs/actions/runs/52075267643)
at `a1e30bd4665d9271b646e91b0f67a9aaf6630280` used Go
`6f1263af4e13f70502187053004d4680d582e043` before running mixed swaps.
[Actions matrix](https://github.com/auenkr/temporal-rs/actions/runs/52077377584)
passed Go→Go, Go→Rust, Rust→Go and Rust→Rust at
`5d5bc5ac02d6d79ba7b9f52d8be02ace062f048e` using the same assertions.

* With just a workflow ID and maximum page size 1, the first page returns
  the current run's started task (event 3). Decode HistoryContinuation and
  verify the SQL owner's run ID, branch token from raw history, version
  history tip (3, 1), first ID 1, next ID 2 and nonempty persistence token.
* Save the wire bytes before signaling. Resume with no run ID after each
  cold loser retry, on the History process committing version 11, and
  again after switching back. Each resume returns the original version 1
  events 2 and 1, then ends. The displaced run's newly appended failure,
  signals and termination do not enter the saved traversal.
* The same cursor paired with the new explicit run ID fails InvalidArgument
  with `RunId in the request does not match the NextPageToken.` A fresh
  omitted-run read selects the new owner at (3, 11). Its cursor also works
  after swapping back. Both suffixes are compared to fully decoded events
  from the corresponding explicit run. These are direct History RPCs on
  PostgreSQL with client-held tokens across History process restarts.

## Public Frontend and direct reverse history during takeover

[Actions run 52080542079](https://github.com/auenkr/temporal-rs/actions/runs/52080542079)
passed all four History swaps on `fc8159e865a80fd020154ba3864d01164e0ed590`
on `t3/history-import-public-reverse`. The direct-only branch remains at
`8785e8c6c361961f0262d95898bd358c06f69f0a`.

The public WorkflowService and direct History RPC receive the same request.
Compare complete response protos including opaque continuation bytes, plus
gRPC codes and messages. Save the public token for subsequent reads. The
fixture asserts peer addresses for History (7234), Go Frontend (7233) and
Rust Frontend (9233). Only public Unavailable responses are retried during
reconnection, with a 20-second deadline per paired read.

Go Frontend stays live throughout every swap. Jobs that build Rust also
start a separate Rust Frontend before signaling, immediately after takeover
and after the cold restart. Stop it between phases because the cluster
helper requires one Frontend member during History replacement. The
Go→Go control uses only Go Frontend.

Both public implementations preserve the original version 1 cursor and
its terminal suffix (2, 1). A fresh omitted-run read selects version 11.
Its cursor survives the swap back. An explicit winner ID paired with the
old cursor returns the same InvalidArgument message as direct History.
The test covers PostgreSQL and public gRPC. It does not measure uninterrupted
availability or keep one Rust Frontend process alive across the swaps.

## One live Rust Frontend across History takeover

[Actions run 52082688028](https://github.com/auenkr/temporal-rs/actions/runs/52082688028)
passed Go→Go, Go→Rust, Rust→Go and Rust→Rust at
`017c70c6501eddc024280bfbfa57d22a7874f7ef` on `t3/history-import-live-frontend`.
The previous comparison stays on `t3/history-import-public-reverse` at
`c72fe534527767d4253b447e057ccd63d57ba0c7`.

All four jobs leave Go Frontend running and start one Rust Frontend before
the started-task import sequence. Reuse one Rust client channel and check
the original PID's executable after each swap and at each comparison.
In [Go→Rust](https://github.com/auenkr/temporal-rs/actions/runs/52082688028/job/161042935113),
Rust Frontend PID 29736 served the initial cursor, both cold retries,
the version 11 commit and the swap back. The corresponding History PIDs
were 29813, 29984, 30101, 30194 and 30261.

`ExpectSecondFrontend` opts into a two-listener topology. Both public
endpoints must report WorkflowService health SERVING and independently
return the expected ring counts and identities via DescribeCluster.
Require Frontends 7233 and 9233, Matching 7235 and Worker 7239 on loopback.
Both must report the History ring present and empty before port reuse,
then exactly one member at 7234. Other fixtures keep the single-member
checks. The paired public and direct assertions still compare full pages,
cursor bytes and error codes and messages. Both live Frontends preserved
the old run's suffix and selected the new owner on fresh reads.

This verifies process continuity and recovery on PostgreSQL. Health and
membership are sampled at swap boundaries. Reverse reads run after ring
convergence and can retry Unavailable for up to 20 seconds. The test does
not establish uninterrupted RPC availability or a single TCP connection.

## M2 readiness delta and lifecycle evidence

M2 base `9c74d33794596915116bca8b68db61a21eeb440c` already includes the
five-second post-acquisition gate and abort-and-join on drain (see
`02cc9dd73`). The earlier `2a1b4f066` experiment was based on the separate
transport diagnostic line before that integration. Do not apply its wait
again. The entire M2 production change is `6f2d020009e36ccb5d8a67df999c722483ccbef7`
on `t3/m2-history-readiness`, seven lines implementing History `join_delay()`.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` sets NOT_SERVING and
waits for acquisition plus five seconds in `go/service/history/service.go:80-100`.
The independent join path at lines 111-128 honors positive delays before
monitor startup. `go/service/history/configs/config.go` binds
`StartupMembershipJoinDelay` to `HistoryStartupMembershipJoinDelay` in
`go/common/dynamicconfig/constants.go:2222-2227`, the global duration
`history.startupMembershipJoinDelay` with default zero. Rust reads the
existing setting and converts nonpositive durations to zero. The existing
`startup/running.rs` scheduler handles cancellation before monitor startup.

[Actions 52094732169](https://github.com/auenkr/temporal-rs/actions/runs/52094732169)
passed both lifecycle jobs and both native standby jobs at
`f94730091728ca2cfa578ad0fa09df58537daa51`. The optional frontend-bootstrap
comparison was outside this workflow's scope. All jobs used disposable
PostgreSQL. The stronger lifecycle run superseded the earlier run before
its replication jobs finished.

* With a two-second configured delay and live Go peers, startup to first
  bootstrap-host log took 2.006 s on Go and 2.025 s on Rust. This measures
  local bootstrap, not propagation to every peer.
* Health Watch initially reported NOT_SERVING. SIGTERM arrived 4.003 s
  (Go) and 4.000 s (Rust) after the initial-shards-ready log. The Go watch
  closed 1.006 s beyond the scheduled five-second deadline and both Rust
  watches (Go alias and native service) closed 1.003 s beyond it. Neither
  process published a late SERVING update and both exited successfully.
* In separate default-config global replication jobs, Go and Rust standby
  receivers replayed unacknowledged task 1048582 across source epoch 1 to 2
  with next=1048576 unchanged. Both matched the two-event local history,
  persisted next=2097152 and retained it through restart and epoch 3.
  The subsequent termination produced exactly the same three-event history
  with redirection disabled. These jobs do not combine delayed joins with
  global failover or measure replication during the stabilization window.

## Delayed membership with global promotion and failback

[Actions 52096582096](https://github.com/auenkr/temporal-rs/actions/runs/52096582096)
passed both pairs on `t3/m2-delayed-global-failover` at
`cafea5716bc8af68e0c7f89ccb9b7d2013e0b1d6`, based on the unmodified M2
handoff `4d02b953`. Only the opt-in eval and workflow changed. Each job used
two PostgreSQL cells, pinned Go Frontend, Matching and Worker, classic
replication, default namespace refresh and a two-second History join delay
on both cells. Each History ran separately, including both Go controls.

| Job | Original active History and bootstrap | Standby History and bootstrap |
| --- | --- | --- |
| 161087517112 returning control | Go 2.013 s | Go 2.011 s |
| 161087516844 returning Rust | Rust 2.038 s | Go 2.004 s |
| 161087517044 outgoing control | Go 2.003 s | Go 2.007 s |
| 161087517038 outgoing Rust | Go 2.018 s | Rust 2.041 s |

The measured interval ends at the first local bootstrap-host log. Before
promotion each cell had to show the expected executable and sole listener
PID, bootstrap before acquisition, direct History SERVING and a unique
History member on its own Frontend. Both cells observed global namespace
versions 1 → 2 → 11. At each ownership move direct missing-execution signals
on all four shards required NotFound from the new owner and structured
NamespaceNotActiveFailure from the old owner. Redirection stayed disabled.

Both database mutable states retained the version-2 started activity and
heartbeat at next event 6 through stale writes. The returning owner completed
once at version 11, rejected replay and delivered no extra activity. Both
databases then had next event 9 and no pending activity. Both local public
forward histories matched in full and both reverse responses reproduced the
same eight events in reverse with no continuation. Rust returning run
`01a2b71e-39d3-74c0-a749-ffe5f35e1ce2`, Rust outgoing run
`fc974b84-3f36-484b-92c7-c8672103c1d9`.

The original ten-minute global deadline, 90-second convergence helper and
activity deadlines remain unchanged. The new persistence check uses that
helper within the parent deadline. The final reads run once after replication
converges. This exercises startup with delayed joins followed by real
failover, not promotion while a node is still joining, a cold restart or
availability of the first RPC during ownership propagation.

## Promotion while the returning History is still joining

[Actions 52098151533](https://github.com/auenkr/temporal-rs/actions/runs/52098151533)
passed all four failback jobs at `4bbff7783287334ed7aa751985ac73f0d4acb33b`
on `t3/m2-promotion-during-join`, based on `51e4ab63`. This is the version
2 → 11 promotion back to the original cell. Both databases first persisted
the live version-2 heartbeat. Capture the returning cell's five-event reverse
page, stop only its History, require departure, then launch the same binary
with a replacement-only 20-second startup membership delay. Keep both Go
Frontends, Matching, Worker and the outgoing History alive. Require direct
NOT_SERVING, an empty History ring on the returning Frontend and no bootstrap
log before promotion, after the first read and after the stale completion.

After UpdateNamespace returned, each job made one public reverse call before
polling namespace propagation. All four returned Unavailable with `Not enough
hosts to serve the request`. Each separate recovery call matched the original
page exactly. Elapsed seconds below are relative to replacement launch, except
for the first RPC duration. Recovery is the observation after ownership and
readiness barriers, not the earliest possible success.

| Job | Returning / outgoing History | First RPC ms | Stale rejection s | Bootstrap s | Recovery start s |
| --- | --- | ---: | ---: | ---: | ---: |
| 161092568199 | Go / Go | 260.8 | 3.272 | 20.002 | 25.111 |
| 161092568198 | Rust / Go | 289.5 | 3.309 | 20.010 | 25.385 |
| 161092568148 | Go / Go | 285.5 | 3.302 | 20.002 | 25.151 |
| 161092567960 | Go / Rust | 277.7 | 2.292 | 20.004 | 25.147 |

After both namespace views changed and a missing-run signal verified demotion,
the outgoing History rejected a single live-token completion with typed
NamespaceNotActiveFailure while the replacement was absent. After rejoin,
all four shards passed ownership probes and both databases still had the
original heartbeat, one started attempt and next event 6. Subsequent stale
heartbeat and terminal writes were rejected. Only the new owner completed
once. Both databases reached next event 9 with no pending activity and both
cells returned matching eight-event forward and reverse histories.

The original ten-minute parent, 90-second convergence and five-second sample
budgets apply. No application retry wraps either sample. Internal Frontend
attempts are not counted. Redirection was disabled. This covers PostgreSQL
and classic replication after confirmed demotion, not stale writes before
the old owner learns of promotion or simultaneous failure of both cells.

## Completion after promotion acknowledgment and before observed demotion

[Actions 52102371208](https://github.com/auenkr/temporal-rs/actions/runs/52102371208)
passed all four jobs at `15ba9bc5de0fda2430f4e3b4a4e05e29ddccbb41` on
`t3/m2-before-demotion`, isolated from `6f0fc20b`. Both cells persisted the
started version-2 activity before restarting only the returning History with
its 20-second join delay. Immediately after UpdateNamespace acknowledged the
move to version 11, issue a missing-run signal, one live-token completion and
a second missing-run signal directly to outgoing History. Both unique probe
IDs hash to the activity shard. Both probes had to return NotFound, the
owner response. All writes returned OK. Later, the outgoing cell returned
typed NamespaceNotActiveFailure while the returning ring was still empty.

Times are milliseconds after the update acknowledgment, rounded. The final
column is the first confirmed demotion in the observation sequence, not the
instant of registry publication.

| Job | Outgoing → returning | Shard | Pre | Write send → OK | Post | Confirmed |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 161106080447 | Go → Go | 3 | 0.843 | 0.846 → 4.061 | 4.768 | 1280 |
| 161106080177 | Rust → Go | 2 | 3.232 | 3.236 → 11.670 | 13.740 | 1277 |
| 161106080393 | Go → Go | 1 | 0.832 | 0.834 → 4.520 | 5.308 | 2296 |
| 161106080453 | Go → Rust | 1 | 1.029 | 1.031 → 5.000 | 6.510 | 2293 |

The outgoing local reverse page retained the original five events and
contained event 7, a version-2 completion with the expected result. First
public reverse reads on the returning cell were Unavailable in all jobs.
After ownership, health and persistence convergence the separate recovery
read matched the outgoing eight-event page exactly. Both database mutable
states had next event 9 and no activity before and after the extra-delivery
check. Both local forward and reverse histories matched with redirection
disabled. There was no resubmission or extra task. Existing parent and
convergence deadlines remain in force. Only observation barriers poll.

[Earlier run 52099852955](https://github.com/auenkr/temporal-rs/actions/runs/52099852955)
passed three jobs. Outgoing Rust job 161097978771 got an empty workflow poll
before it could establish the window. Its standby namespace Worker started
after the poll began. The final fixture observes that Worker's startup before
creating the workflow on the first move, without retrying the poll or adding
a wait between the second move's acknowledgment and the write. This is a
behavioral bracket on one shard per run. It does not establish the precise
cache switch time, a write overlapping the switch itself, or a production
failure rate. No service code changed.

## Interrupted multi-batch import before the first execution row

M2 handoff `t3/m2-import-interrupted` starts at `wip/m2-id-reuse`
`aff08d2d325170d1c8efe7a861982754fbf4d5b6`. Take test `9b997c5cf` then
production fix `25336cd77798ec308f8f3978b9d264950e8e3298`. The prior fresh
import restarted between two single batches. Duplicate and gap controls used
existing rows. A fresh continuation can already have a staged branch while
`ExistsInDB` remains false.

[Baseline 52114886172](https://github.com/auenkr/temporal-rs/actions/runs/52114886172)
passed Go → Go (161146084734). Go → Rust and Rust → Rust rejected the first
duplicate with InvalidArgument `event ID mismatch`. Rust → Go resumed and
handled the gap on Go, then failed on Rust replay of the final two batches.
Pinned Go `6f1263af4e13f70502187053004d4680d582e043` distinguishes fresh
initialization from restored state in `service/history/ndc/history_importer.go`.
`branch_manager.go` verifies event order against the common ancestor before
applying a continuation. Rust now uses that path for token-only branches too.
Validate batch continuity and version consistency before duplicate handling.

[Fixed run 52116252972](https://github.com/auenkr/temporal-rs/actions/runs/52116252972)
passed Go → Go 161150427567, Go → Rust 161150427254, Rust → Go 161150426917
and Rust → Rust 161150427248 at `25336cd77`. Each job ran the focused
`INTERRUPTED_IMPORT=true` overlay and the existing full import suite on
PostgreSQL. Pinned Go peers stayed live through each focused trial.

1. Stage nodes 1 and 3 in one request. SIGKILL History and require a new
   process, correct binary, membership and readiness. Replay node 3 with the
   returned token. Expect `events_applied=false`, next ID 4, no execution and
   two physical nodes. Use the duplicate response token for the next calls.
2. Send node 5 out of order. Require Aborted, exact message and typed
   RetryReplicationFailure for this execution from (3,1) to (5,1). No extra
   rows. Resume nodes 4 and 5 together. Expect next ID 6 and four nodes.
3. SIGKILL again, return to the first implementation and replay both final
   batches. Expect no application and no new nodes. Commit the returned token
   once. After a third SIGKILL the other implementation must read node IDs
   `[1 3 4 5]` and all four original blobs exactly, with one execution row.

Crashes occur between acknowledged RPCs. This does not simulate a torn SQL
write or a lost response followed by replay with an older token. Other stores,
mixed-version requests and divergent continuation branches remain outside
this comparison.

## Lost import replies and replay with the older prefix token

M2 can take `t3/m2-import-lost-response` on top of preserved `dde761298`.
[Actions 52119871853](https://github.com/auenkr/temporal-rs/actions/runs/52119871853)
passed Go→Go, Go→Rust, Rust→Go and Rust→Rust at
`ceb725fc516e6c04972ab4ed73cf842ade2c6ef6` including interrupted and full
import regressions with Go peers. No production change was needed.
[Calibration 52118573574](https://github.com/auenkr/temporal-rs/actions/runs/52118573574)
failed the fixture's guessed record version 1. Pinned Go and Rust both stored 2.

At Go `6f1263af4e13f70502187053004d4680d582e043`, see
`service/history/ndc/history_importer.go` lines 278–317 for persistence before
token serialization and lines 318–349 for creation from a staged token.
`LOST_IMPORT_RESPONSE=true` places a loopback gRPC relay between the caller
and direct History. The test forwards the decoded request once, checks the
upstream success and independent PostgreSQL row counts, then stops the relay
while its handler withholds the response. Both downstream calls must return
Unavailable with nil response and unchanged request token. Retries are disabled.

1. Stage nodes 1 and 3. Lose the reply for 4 and 5 after SQL shows zero
   executions and four nodes. SIGKILL History and replay 4 and 5 with the
   prefix token. Go returns OK, applied=true and next ID 6. SQL now has six
   physical rows with IDs `1,3,4,4,5,5`.
2. Commit using the replay token. Lose that reply after one execution and six
   nodes are visible. SIGKILL back to the first implementation. Repeating the
   commit returns AlreadyExists with `duplicate task, completing it`.
3. SIGKILL into the second implementation again. The current run still owns
   version 1. Record version 2, next ID 6, execution data/state hashes and the
   ordered physical node digest survive retry and cold read unchanged. Raw
   history returns `[1 3 4 5]` and all four original blobs exactly once.

This covers downstream transport loss after successful upstream completion
on PostgreSQL. It does not exercise partial SQL writes, a crash inside the
History handler, concurrent retries or other persistence backends.

## Interrupting a live execution commit after staging

M2 handoff `t3/m2-import-handler-crash` extends preserved `166ccd2ca`.
[Actions 52122581692](https://github.com/auenkr/temporal-rs/actions/runs/52122581692)
passed at `378cd7959c2241efc6acc860b3fec99768577405` for Go→Go, Go→Rust,
Rust→Go and Rust→Rust including lost replies, interrupted staging and the
full import suite. No production changes. Go pin `6f1263af4e13f70502187053004d4680d582e043`
stages in `service/history/ndc/history_importer.go` lines 278–317 and creates
the execution in a separate commit RPC at lines 318–349.

`IMPORT_HANDLER_CRASH=true` stages four nodes and retains the final token.
An Actions-only PostgreSQL AFTER INSERT trigger restricted to this run holds
a transaction advisory lock and sleeps, raising on expiry. The observer checks
the lock on both sides of independent SQL reads showing zero execution rows,
zero current owners and the same four physical nodes. Only then does it
SIGKILL History. Go job 161170648139 logged PID 27015 inside the gate at
14:36:15.718 UTC and Unavailable (EOF) at 14:36:15.727 UTC on 2026-12-27.

After client failure the harness explicitly terminates the sleeping database
backend if it still holds the marker, verifies rollback and removes the gate.
This tests takeover after rollback, not autonomous PostgreSQL disconnect
detection or takeover while an old transaction still holds locks. A fresh
History process commits the unchanged token once with no applied events or
returned token. The physical node digest stays unchanged and one owner exists.
After another SIGKILL the original implementation returns AlreadyExists with
`duplicate task, completing it` on replay. Record version 2, next ID 6, write
version 1, execution hashes and physical rows remain stable. Cold raw nodes
`[1 3 4 5]` match all four source blobs. Other stores and crashes during the
staging RPC itself are outside this test.

## M2 concurrent commit and lock takeover queue

Queue `b601dc86d..669db5572` with `b601dc86d..8887e78b2`. These are independent
controls. In Actions `52125803327` at `f33043dae` both Rust-first jobs failed
with Unavailable while the Go-first jobs passed. Rechecking the current owner
under the target lease in `f7e1c24ea` passed all four jobs in `52127813281`.
Use that change once. `b729cd078` in the sibling lease branch has the same
stable patch ID but that branch alone lacks the concurrent final-token case.

Keep the entire `CONCURRENT_IMPORT` branch through its early return. Require
one success and one AlreadyExists with `duplicate task, completing it`, then
the same duplicate on warm and cold replay. For the following handler crash
path use the `import_release` sequence and 120-second bound from `c54ed489a`
instead of the old sleeping trigger. Keep the same blocked shard waiter and
natural rollback checks from `52127892196`. Preserve both workflow steps,
the natural disconnect marker and both cold node checks. Append both evidence
sections when resolving the documentation conflict. The separate runs do not
establish combined verification or simultaneous multi-host writes.

## Two callers committing the same final token

M2 delta on preserved `b601dc86d` is `f33043dae` (fixture and workflow)
then `f7e1c24ea47820aa6a788b87b8dd4811559c3b27` (Rust ownership fix).
[Baseline 52125803327](https://github.com/auenkr/temporal-rs/actions/runs/52125803327)
passed both Go-first jobs at Go pin `6f1263af4e13f70502187053004d4680d582e043`.
Go job 161180936622 returned one OK and one AlreadyExists with `duplicate
task, completing it`. Both Rust-first jobs returned Unavailable with `import
run already exists` to the loser. In `lock_import` the pre-lease lookup could
see no owner, then the target lease wait allowed another caller to commit.
Rust now checks current ownership again under that lease before classifying
a duplicate. This adds one current lookup for commits initially seeing no
owner or the target itself. A different owner appearing there yields a
retryable current-run change rather than proceeding without its lease.

[Verified 52127813281](https://github.com/auenkr/temporal-rs/actions/runs/52127813281)
passed all four directions at `f7e1c24ea`, including the older import suites.
`CONCURRENT_IMPORT=true` sends cloned final requests over independent direct
History connections with retries disabled. A run-specific PostgreSQL trigger
holds the insert open for two seconds. Both gRPC OutPayload notifications,
the transaction marker, zero replies, zero visible executions/current owners
and four unchanged physical rows must overlap. One empty successful response
and one exact Go duplicate are required regardless of caller order. Warm and
cold retries must return the same duplicate. One execution owns the workflow,
record version 2, next ID 6 and write version 1. Execution hashes and staged
node digest remain stable across replay, with exact cold blobs `[1 3 4 5]`.

Both callers use one live History process. Only after both replies and warm
replay does the fixture kill History and start the second implementation.
This covers overlapping client RPCs, not simultaneous entry into the server
critical section, multi-host writers, competing run IDs or lock takeover.

## Competing final commits across two live History hosts

M2 picks on preserved `669db5572` in order are `602b6c391` (peer, redirect
and completed commit transfer), `7ff23b7a4` (registered health name), then
`b8769a6f72841d175541673578a9627e38ea2d24` (in-flight transfer and retry race).
[Actions 52136295794](https://github.com/auenkr/temporal-rs/actions/runs/52136295794)
passed both cases and all earlier import suites in Go→Go, Go→Rust, Rust→Go
and Rust→Rust. No new production fix. Keep the earlier `f7e1c24ea` ownership
recheck. [Initial run 52131806985](https://github.com/auenkr/temporal-rs/actions/runs/52131806985)
used the wrong health name despite a joined peer. The cluster harness uses
`temporal.api.workflowservice.v1.HistoryService` for both implementations.
[Run 52133800504](https://github.com/auenkr/temporal-rs/actions/runs/52133800504)
verified the completed commit case after that correction.

Two processes share PostgreSQL and membership on the same Actions runner.
The second uses gRPC 7334 and membership 7034. Go Frontend reports two
History members. Direct ownership probes select a shard on 7234 and the
pinned Go workflow hash picks a target there. During the first open insert,
7334 must return Aborted with exactly one ShardOwnershipLostFailure naming
7234 as owner and 7334 as current host, with the exact message from Go
`common/serviceerror/shard_ownership_lost.go`. The fixture follows this
redirect explicitly. Both owner payloads must be outstanding before commit.

* `MULTI_IMPORT` completes the race, checks a warm duplicate, kills the owner
  and checks the first replay on the surviving host against the SQL snapshot.
* `TRANSFER_IMPORT` kills the owner with both calls outstanding. Both return
  Unavailable. The original peer remains serving, membership shrinks to one,
  DescribeHistoryHost includes the target shard and SQL range increases.
  No backend termination is used. Zero executions, zero current owners and
  the original four nodes must survive before both clients retry once on
  independent connections to 7334. Both payloads again overlap an open insert.
  Jobs 161214567737 and 161214567820 observed shard 2 range 1→2, survivor PIDs
  6208 and 7163 respectively, and opposite winning callers.

Each race that completes yields one empty OK and one AlreadyExists with
`duplicate task, completing it`. Replay preserves one execution and owner,
record version 2, next ID 6, write version 1, state/data hashes and physical
history digest. All four raw blobs match `[1 3 4 5]`. The shared cold-nodes
log marker refers to the transferred shard. In the interrupted case the read
is warm after retry on the survivor. These are direct History clients with
explicit routing, no automatic Frontend retry, network partition or split
brain. The gate proves overlapping RPCs, not simultaneous critical sections.

## Takeover before rollback of a disconnected import

`wip/m2-import-lock-takeover` extends b601dc86d. The handler crash fixture now
uses a sequence visible across transactions to release the AFTER INSERT gate.
After SIGKILL of History, its PostgreSQL transaction still holds the marker.
Start replacement History while the original statement remains paused.
Actions 52125567517 at 39c5fe4ea showed that all pairs block during startup
on `SELECT range_id FROM shards WHERE shard_id = $1 FOR UPDATE`.

Actions 52127892196 at c54ed489a2d6aeed25b055efdab8a3be68e347a8 requires
that precise transaction ID wait. `pg_blocking_pids` identifies the original
marker holder as blocker. The same waiter must still be blocked after checking
zero execution rows, zero current owners and the four unchanged staged nodes.

| History replacement | Job | Original backend | Waiting backend | New History PID |
| --- | --- | --- | --- | --- |
| Go to Go | 161187615659 | 790 | 972 | 6336 |
| Go to Rust | 161187615649 | 1006 | 1181 | 7153 |
| Rust to Go | 161187615630 | 809 | 989 | 6367 |
| Rust to Rust | 161187615342 | 834 | 1025 | 6492 |

The trigger returns normally on release. PostgreSQL detects the disconnected
client and rolls back without backend cancellation or termination. Before
submitting the replacement RPC, the fixture verifies backend and marker
absence, unchanged token, zero execution and current rows, and identical staged
history. All pairs committed once and passed cold duplicate rejection, exact
raw nodes `[1 3 4 5]`, lost replies, interrupted staging and the full import
suite. The gate keeps its 120-second failure bound. This measures overlapping
shard acquisition on PostgreSQL 17.5. It does not measure disconnect detection
while a statement sleeps indefinitely or two simultaneous commit RPCs.

## Combined M2 verification, 2026-12-28

[Actions 52242188206](https://github.com/auenkr/temporal-rs/actions/runs/52242188206)
passed at `866566f24` on Go→Go (161553980712), Go→Rust (161553980961),
Rust→Go (161553980823) and Rust→Rust (161553980421). This resolves the
earlier coordination queue. The prerequisite lease recheck from `f7e1c24ea`
is present once as `b26112e5c`. The four multi-host picks through `d79274d96`
change only the harness, workflow and notes.

All four logs showed both retries outstanding on the surviving host with
an uncommitted insert, exact nodes [1 3 4 5] for the in-flight, post-commit
and concurrent controls, and natural disconnect with rollback=0|4 for
the blocked takeover. The successful races required one OK and one
AlreadyExists. Clients followed redirects explicitly. This run does not
exercise automatic routing or a network partition.

## Overlap and ordering on a staged continuation

Branch `wip/m2-import-batch-order` builds on `8887e78b2`. The interrupted
fixture already covered a duplicate and a single gap separately. With nodes
1 and 3 staged, the new cases send multiple batches in one continuation.

[Baseline 52132505010](https://github.com/auenkr/temporal-rs/actions/runs/52132505010)
at `149040cdf` showed both Go receivers rejecting `[3,4,5]` with Internal
`cannot add version history with a lower event id 3. Last event id: 3`.
Both Rust receivers skipped the whole request as a duplicate and returned
`event ID mismatch` for nonconsecutive batches. The initial fixture assumed
a duplicate response for the overlap. [Trial 52132589565](https://github.com/auenkr/temporal-rs/actions/runs/52132589565)
at `6f1aa75f9` fixed validation and passed both Rust receivers while both
Go receivers still rejected that assumption.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` validates each blob
before checking its boundary with the preceding blob in `replication_task.go`.
`GetOrCreateHistoryBranch` scans batch starts. When a new batch follows a
duplicate, `history_importer.go` applies the full request without trimming
the prefix. The rebuilder rejects the first repeated batch's last ID.
Rust now checks that boundary using the existing version-history helper on
a copy. A pure duplicate still succeeds with `events_applied=false`.

[Final 52133975338](https://github.com/auenkr/temporal-rs/actions/runs/52133975338)
at `dc789c78840c0c12c9f7c7a374d9a665bf8625af` passed Go→Go 161207160281,
Go→Rust 161207160120, Rust→Go 161207159816 and Rust→Rust 161207160229,
including the full import suite. `[4,4]`, `[5,4]`, `[3,5]` and `[4,5,4]`
return InvalidArgument `event slices are not consecutive`. Repeating event
4 inside one blob returns InvalidArgument `event ID mismatch`. Node 5 alone
still returns Aborted with the typed retry range. After each rejection SQL
shows zero execution and current rows and the same ordered digest of both
physical nodes. Reuse the duplicate response token to apply `[4,5]`, restart,
replay, commit and restart again. All four cold blobs match exactly at nodes
`[1,3,4,5]` with one execution and four physical nodes.

These cases use a single version and a fresh staged branch on disposable
PostgreSQL. They leave divergent branches, mixed versions and concurrent
writers during rejection untested.

## Rejected overlap racing a valid continuation

M2 pick `81c79fe8c00fdd8b94372ff429c793a828e02faf` on `dd9e3bd7b` extends
`INTERRUPTED_IMPORT` in place. The base already checked sequential errors.
[Actions 52138793222](https://github.com/auenkr/temporal-rs/actions/runs/52138793222)
passed Go→Go 161222582971, Go→Rust 161222582837, Rust→Go 161222582498 and
Rust→Rust 161222582864 including the full import suite. Go pin remains
`6f1263af4e13f70502187053004d4680d582e043`. No new Rust change was needed.

The second implementation receives two clones of the same prefix token.
A run-specific PostgreSQL BEFORE INSERT trigger holds valid `[4,5]` at node
4 for two seconds. A second direct connection sends `[3,4,5]` after the
transaction marker appears. Require its gRPC OutPayload, unchanged physical
prefix digest, no execution or current row, marker still held and no valid
reply yet. Both receivers reject the overlap with nil response, Internal,
`cannot add version history with a lower event id 3. Last event id: 3` and
no details. The valid caller alone advances to next ID 6 with applied=true.

After restart, replaying the accepted suffix with its returned token reports
applied=false. Commit once, restart again and require AlreadyExists with
`duplicate task, completing it` on commit replay. The ordered physical row
digest stays fixed from acceptance through replay. One execution and its
current owner retain record version 2, next ID 6, write versions 1 and stable
execution/state/current data hashes. Cold raw nodes `[1,3,4,5]` match every
source blob exactly.

The mixed jobs showed different response timing. The Go receiver's rejection
was available at the blocked-prefix check. Rust's arrived about 1.94 seconds
later. This asserts overlapping RPCs and exact outcomes without imposing a
response order or latency guarantee. Only valid-first, same-version requests
on one History owner are covered. No routing or mixed-version changes.

## Combined staged overlap and multi-host verification

The receiver at `f5508a7fd` lacked staged validation. Commit `1da8ef916`
integrated it through `dc789c788`. The only remaining difference in the
import engine from that source was the current-owner lease recheck. The
overlap fixture reuses the multi-host outbound payload observer.

[Actions 52251641228](https://github.com/auenkr/temporal-rs/actions/runs/52251641228)
at `f45e977a4` ran the combined fixture once per pair. Go→Go 161584060378,
Go→Rust 161584060844, Rust→Go 161584060668 and Rust→Rust 161584060715
all passed the import tests and logged durable nodes 1,3,4,5, record
version 2 and next event ID 6. The overlap case is valid-first, same-version,
single-owner and imposes no latency constraint. The multi-host transfers
are separate controls. The workflow concluded failure because the final
Go→Go package formatting step flagged the standalone promotion guard.
[The isolated formatting recheck](https://github.com/auenkr/temporal-rs/actions/runs/52254240296)
passed at `414afe0e4` after whitespace-only Rust changes. The comparison
matrix was not repeated.

## M2 queue for automatic import routing

Queue `t3/history-import-auto-route` range `d79274d96..4cbf6e742` once.
Fixture `dab82dce7` and evidence-only `4cbf6e742` apply cleanly over
`1f3eabc8d`. Preserve the explicit transfer, blocked takeover and staged
overlap controls. No production changes are needed.

[Source Actions 52138804014](https://github.com/auenkr/temporal-rs/actions/runs/52138804014)
passed all four owner pairs. AUTO_IMPORT seeds only the initial non-owner
and uses explicit bounded backoff. It covers neither dynamic client discovery
nor the default retry budget. The survivor read is live. Combined verification
remains pending.

## M2 queue for a divergent staged import

Queue `wip/history-import-divergent-swap` once. First reconcile the missing
mixed-version fixture `9c6239683` and notes `0a5b3426e` with the combined
multi-host and overlap controls. Then apply `d9cca715b` (eval and workflow),
`77124d417` (Rust), and `678525f9f` (evidence) in order. The Rust patch
applies cleanly at `b44144ea8`. The fixture and workflow need reconciliation.

[Baseline 52139866521](https://github.com/auenkr/temporal-rs/actions/runs/52139866521)
exposed Rust rejection of divergent continuation and Go fork tokens.
[Source run 52141762850](https://github.com/auenkr/temporal-rs/actions/runs/52141762850)
passed all four owner pairs. Scope is one sequential, batch-aligned fork
before publication. Preserve both branch reads and the 6/11/11 SQL check.
Combined verification remains pending.

## M2 queue for default retry exhaustion

After the queued static routing fixture through `4cbf6e742`, apply
`t3/m2-import-default-retry` fixture `685928629` and notes `9c6fdb0c7`
once. The combined range from `d79274d96` applies cleanly at `eb83a50eb`.
No service changes. Combined verification remains pending.

[Source run 52141591388](https://github.com/auenkr/temporal-rs/actions/runs/52141591388)
passed all four pairs. The default two attempts exhausted with Unavailable.
Before explicit same-token replay, the fixture verified the surviving owner,
rollback, absent execution and current rows, and unchanged staged nodes.
Unavailable alone does not establish rollback. One replay committed and
the other returned AlreadyExists. The bounded backoff control recovered
without application retry. Both cases use a static non-owner seed.

## Overlap rejected on the first cold continuation

M2 pick `9921a2c418a1736fed02e8974e19ebce78510a42` on `177f90531` from
`wip/m2-import-overlap-first`. [Actions 52141193700](https://github.com/auenkr/temporal-rs/actions/runs/52141193700)
passed Go→Go 161230335680, Go→Rust 161230336007, Rust→Go 161230335795 and
Rust→Rust 161230335802, including the valid-first race and full import suite.
Go pin `6f1263af4e13f70502187053004d4680d582e043`. No Rust change needed.

The earlier sequential checks refresh the token with a duplicate request.
Here a fresh target stages `[1,3]` and the replacement's first import sends
`[3,4,5]` with that original token. Require nil response, Internal,
`cannot add version history with a lower event id 3. Last event id: 3` and
zero details. After rejection and again after killing and restarting the
receiver, the token bytes and ordered physical prefix digest are unchanged,
with no execution or current row. The next call applies `[4,5]` once and
returns next ID 6. No intervening token refresh or restaging occurs.

Both orderings share cold suffix replay, commit, cold duplicate commit and
raw blob checks. All jobs retained nodes `[1,3,4,5]`, one current execution,
record version 2, next ID 6, write versions 1 and unchanged hashes across
commit replay. This new sequence orders the calls by waiting for rejection
before restart. It covers a single-version PostgreSQL branch and makes no
claim about simultaneously executing two requests in reverse order.

### Mixed versions on a staged continuation

[Actions 52137205929](https://github.com/auenkr/temporal-rs/actions/runs/52137205929)
at `9c62396836a86d5d40bcf6aaf7b98822784463c8` passed Go→Go 161217502195,
Go→Rust 161217501816, Rust→Go 161217502075 and Rust→Rust 161217502027.
Each job ran the new mixed fixture and the existing suite on disposable
PostgreSQL with Go peers pinned at `6f1263af4e13f70502187053004d4680d582e043`.

After staging through event 3 at version 1 and restarting History, use the
continuation from a duplicate of node 3. Advertise versions 1 through event
3 and 11 through event 5. In a single RPC, mixing version 1 and 11 across
blobs (3,4), (3,5) or (4,5), or inside one blob (4,5), returns InvalidArgument
`event version mismatch` without details. This takes precedence over the
cross-blob gap in (3,5). Within one blob, repeating ID 4 while changing its
version returns InvalidArgument `event ID mismatch` without details. Every
rejection preserved the ordered SQL digest of nodes 1 and 3 and left zero
execution and current rows.

The same token accepted events 4 and 5 together at version 11. Restarting
on the original owner and replaying returned EventsApplied=false with next
ID 6. Commit and another restart exposed exactly the four expected blobs at
nodes 1,3,4,5 and version endpoints (3,1),(5,11). SQL showed one execution,
four physical nodes, next ID 6 and write version 11 in both execution tables.
No Rust change was needed. Version 11 is synthesized from the source suffix.
This tests sequential takeover on one branch, leaving actual namespace
failover, competing writers and divergent continuations outside the fixture.
