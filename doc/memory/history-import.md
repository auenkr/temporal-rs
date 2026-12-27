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

## First public reverse read at replacement History health

[Actions 52086120815](https://github.com/auenkr/temporal-rs/actions/runs/52086120815)
passed all four jobs at `4ab85dc9e5496aaaa8d3f3e9a921418328be2d7d` on
`t3/history-reverse-first-read`. The separate `history-reverse-first-read`
workflow overlays only the diagnostic files under `evals/history-reverse-first-read`.
It leaves the verified live import fixture unchanged.

Each job kept the same Go and Rust Frontend PIDs and warmed public channels
through three replacements (second, first, second). Both had to observe an
empty History ring before relaunch. After the first direct History SERVING
observation, both calls started within 12–100 microseconds, before the
explicit convergence wait. Both membership views had to converge afterward.
The test records each public call in `first-read.jsonl` with peer, PID,
status, message, timing relative to health and full protobuf equality.

| History transition | Go Frontend first OK | Rust Frontend first OK | Unavailable recovery completion in ms since health |
| --- | --- | --- | --- |
| Go → Go | 3/3 | 3/3 | none needed |
| Rust → Go | 3/3 | 3/3 | none needed |
| Go → Rust | 1/3 | 3/3 | Go 429.746, 427.644 |
| Rust → Rust | 0/3 | 2/3 | Go 417.394, 610.518, 435.316 and Rust 293.747 |

Of 24 first calls, 18 returned the exact suffix immediately on attempt one.
Four Go Frontend failures reported connection refused at 127.0.0.1:7234.
In Rust → Rust round two both reported `Not enough hosts to serve the request`.
All six Unavailable calls recovered on attempt two, issued 100 ms after the
error. Every successful response matched the Go baseline for the omitted-run
cursor after event 3, including events 2 and 1 and no further token.

Direct health alone did not guarantee first-call availability. These are
observations from one PostgreSQL matrix with a terminated workflow and no
concurrent import ownership change. Membership may already have converged
naturally at sampling. The client disables configured retries, but internal
Frontend retries can affect timing. This does not isolate the root cause or
establish failure rates for production.

## Why the first reverse call can return Unavailable

The original [run 52086120815](https://github.com/auenkr/temporal-rs/actions/runs/52086120815)
showed Go dial failures during shutdown preceding later refused responses.
In Rust → Rust round 2 both resolvers added History after their public RPCs
failed. To distinguish these paths, `t3/history-reverse-transport` adds UTC
health timestamps, Go gRPC connectivity logging and passive `ss` snapshots
of port 7234 with process IDs. No RPCs, retries or deadline changes were
added. The first tracing run failed formatting. After indentation correction,
[run 52089097137](https://github.com/auenkr/temporal-rs/actions/runs/52089097137)
passed all four jobs at `56fd07fb87466ba3878a54cbfe4d62c17ebf0306`.
20/24 first calls matched exactly. The four failures below all returned
Unavailable and recovered exactly on attempt two. Times are UTC on December
27, 2026, within each job. Durations start at observed direct SERVING.

* **Resolver lag on Go.** Go → Rust round 1 observed health at 09:43:40.834.
  Rust had added History at 40.791 and succeeded in 20 ms. Go returned
  insufficient hosts at 41.117, added History at 41.147 and recovered at
  +389 ms.
* **Resolver lag on Rust.** Rust → Rust round 1 observed health at
  09:45:01.548. Rust returned insufficient hosts at +193 ms and added
  History at 01.875. Go added it at 01.706 and succeeded at +221 ms.
  Rust recovered at +491 ms.
* **Previous dial error on Go.** Rust → Rust round 3 lost the member at
  09:45:03.107. Go dialed 7234 at 03.108, received connection refused and
  entered TRANSIENT_FAILURE on channel 8, subchannel 9. The last shard
  acquisition logged at 03.521, health at 03.634, Rust resolver addition at
  03.695 and Go addition at 03.724. Rust succeeded at +186 ms. At 03.828
  and 03.866 History PID 31876 was listening and Rust PID 31516 had an
  established socket. Go PID 31360 had none. Go surfaced the earlier refusal
  at 03.891 with no intervening new dial failure. The same subchannel then
  moved through IDLE and CONNECTING to READY. Go recovered at +573 ms.
* **Go → Rust round 3** showed the same ordering. Go dial failed at
  09:43:46.665, health succeeded at 47.348, Go added the member at 47.403,
  Rust succeeded at +190 ms, Go returned refusal at 47.622 and recovered
  at +379 ms.

Rust History publishes health after initial shard acquisition in
`rust/crates/temporal-server/src/services/history.rs`. Peer resolvers and
existing gRPC channels converge independently. A refused status can carry a
previous transport error even after the member returns and the listener is
serving. Socket snapshots can miss short connections and Go core logs have
second precision, so use their ordering alongside timestamped dial and
resolver logs. The trace does not measure every network attempt or establish
why startup timing differs. No service behavior changed.

## History readiness ordering parity

Pinned Go `6f1263af4e13f70502187053004d4680d582e043`,
`go/service/history/service.go` Service.Start, starts the handler and
listener, then launches membership startup with an optional positive
`history.startupMembershipJoinDelay` (default zero). The independent health
task waits for InitialShardsAcquired and a cancellable five-second
stabilization interval. Rust already started serving before scheduling
membership, but used the default zero join delay regardless of configuration
and published both health names immediately upon initial acquisition.

`t3/history-readiness-parity` uses the existing cancellable membership
scheduler with the configured delay. After acquisition, replication runs
concurrently with Go's exact five-second stabilization interval. The
readiness task owns both futures and drain aborts and joins it before
clearing health. This changes when health is advertised, without delaying
RPC handling, adding a test sleep or requiring peer acknowledgments.

[Actions 52091608651](https://github.com/auenkr/temporal-rs/actions/runs/52091608651)
passed all four jobs at `2a1b4f06610c33668c59732ae84a9cfc2d990af4`.
All 24 first calls returned the exact suffix, including 12/12 after Rust
replacement versus 8/12 in traced baseline 52089097137. No recovery calls
ran. First attempts still precede the convergence wait with unchanged
five-second deadlines. The launch-time lower bound is checked after calls.
Rust → Rust launches took 5.613, 5.600 and 5.687 seconds to observed health.
In round 1 the last acquisition logged at 10:08:42.533 UTC, Rust and Go
resolvers added History at 42.641 and 42.843, and health passed at 47.690.
The Go History subchannel reached READY during second 42.

The earlier health signal exposed resolver lag and reconnect backoff in
this fixture. Stabilization gives those processes time to recover without
guaranteeing peer convergence. One loopback PostgreSQL matrix cannot rule
out longer outages. Nonzero configured join delay, drain during stabilization
and global replication were not exercised by this matrix. The five-second
startup cost also applies to standalone Rust History.
