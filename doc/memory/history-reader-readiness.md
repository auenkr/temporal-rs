# Offline pre-cutover replication reader check

Use `evals reader-readiness < snapshot.json` on an existing export. The
command reads stdin, writes a JSON array to stdout and exits nonzero on
invalid input or any status other than `caught-up`. It takes no address,
opens no database or RPC connection, and cannot repair or advance a reader.

## Snapshot contract

Use one consistent snapshot of the source shards and an independently
recorded cutover boundary per source shard. This example intentionally
omits all rows to demonstrate the fail-closed case.

```json
{
  "SourceShards": 2,
  "DestinationShards": 4,
  "DestinationCluster": 2,
  "RequiredNext": [1048601, 1048631],
  "Rows": []
}
```

- Counts must be positive, at most 65536, and one must divide the other.
  DestinationCluster is the positive destination initial failover version.
  Use the actual topology and cluster identity for this direction.
- RequiredNext is ordered by source shard IDs 1 through N. To include task
  T require T + 1. Never derive a cutover target from the reader being
  checked. Missing or nonpositive targets fail validation.
- Supply one row per source shard. Each row has integer `Shard` and `Range`
  from the shards table and `Hex` containing the hex-encoded protobuf
  ShardInfo data. Shard and range must agree with the payload. Duplicate,
  corrupt and unexpected rows fail validation. Keep raw exports private.
- The checker uses Go MapShardID and replication queue category 3. For
  each mapped pair it checks reader ID (destination cluster shifted left
  32 bits) plus destination shard. In this example shard 1 needs readers
  for 1 and 3, shard 2 for 2 and 4. A sibling cannot substitute for either.
- A missing row yields `missing-shard`. An absent queue or destination key
  yields `missing-reader`. Ignore the numeric Next placeholder in either
  case. Unsupported scopes or inconsistent lane minima yield `invalid-reader`.
  Single-stack and canonical three-scope universal immediate readers use
  the overall inclusive minimum. Below cutoff is `behind`, equality or
  greater is `caught-up`. No isolated-lane readiness is inferred.

## Evidence and limits

[Run 53004634657](https://github.com/auenkr/temporal-rs/actions/runs/53004634657)
at 1a2a0b69e used `history-tiered-ack.yml` with only `reader_readiness=true`.
Fresh Actions PostgreSQL stores and normal cluster connection supplied
the fixture. The probe used one read-only transaction per observation.
No workflow was submitted. Both pinned Go and Rust sources showed four
missing readers before connection, then next positions 1048576, 1048576,
1048576 and 1048587. The fixture floor of 1 checks establishment only.
Rechecking identical bytes with shard 4 set to 1048588 failed only that
shard. Offline controls covered equality, a missing mapped sibling, a
different cluster, missing shard and cutoff, inconsistent tiered progress
and predicate groups. Unequal topology was exercised offline only.

This verifies durable coverage of supplied boundaries. It cannot certify
snapshot freshness, continuity before reader creation, actual destination
history, or writes after capture. A cold sender may start at the shard
end when the reader is absent. Reconcile earlier history separately and
repeat for each destination. See [failback epochs](m3-failback-epoch.md)
and [tiered scope semantics](history-tiered-replication-ack.md).

## Known-run continuity before reader setup

Run `evals history-continuity < known-runs.json` separately from the reader
check. This offline command takes a nonempty JSON array. Each entry needs
the following fields.

| Field | Evidence |
| --- | --- |
| `NamespaceID`, `WorkflowID`, `RunID` | Same explicit identity for both local exports. Disable cross-cluster redirection. |
| `SourceNext` | Independent next event ID for the authoritative branch at the export boundary. |
| `Source` | Base64-encoded binary `temporal.api.history.v1.History` with all pages concatenated in order, events 1 through SourceNext minus one. |
| `Destination` | Same format for the destination, preserving original event IDs. |
| `DestinationNotFound` | Set true and omit Destination only for confirmed absence. Never translate an unavailable endpoint, incomplete page or permission error into absence. |

Output contains inclusive `Missing` and `Different` event ID ranges per run.
Different means unequal protobuf events at the same ID. Null means no
such ranges. Any gap, mismatch or invalid input exits nonzero. Duplicate
identities, incomplete sources and extra, repeated or reordered destination
events fail validation. The tool does not discover workflows or authenticate
the supplied identity labels. Keep raw payloads private.

### Paired evidence

[Run 53007071149](https://github.com/auenkr/temporal-rs/actions/runs/53007071149)
at 26a650341 passed `history-tiered-ack.yml` with only
`reader_continuity=true`. Pinned Go and Rust History sources each started
two local shard-1 workflows before connecting the Go standby. One was
terminated. All four destination readers were absent, then established.
After namespace promotion a third workflow on shard 1 replicated normally.
The durable tiered minimum reached 1048603 past retained task 1048601 on
Go and 1048600 on Rust. The control histories matched. Both older runs
were absent on each standby, blocking continuity for events 1–2 and 1–3.
These local histories predated global replication eligibility. This does
not demonstrate loss of tasks already queued for a connected destination.

[The first comparison](https://github.com/auenkr/temporal-rs/actions/runs/53006124764)
exposed Go Frontend's specific InvalidArgument history-not-found response,
which also mentions retention. The fixture requires that exact response
or NotFound, checks the namespace UUID and verifies zero execution, current,
tree and node rows for the fresh destination run. The source boundary comes
from executions. Offline tests also cover interior gaps and changed events.

### Before requesting backfill

1. Inventory every expected run, including predecessors and successors,
   and pin the authoritative branch, versions and cutover boundaries.
   Obtain complete source pages while retained. Resolve retention, archival
   and access failures before treating missing data as recoverable.
2. Check the destination namespace, shard mapping, current owner and any
   competing branch. Investigate divergent events separately. Never infer
   that a newer owner can be overwritten from a missing event range.
3. Confirm a supported recovery path and remote history access. See
   [closed snapshot backfill](history-state-backfill.md) and
   [open workflow restrictions](history-state-open.md). A running workflow
   cannot be restored by forcing a closed snapshot.
4. After separately authorized recovery, repeat both checks on consistent
   exports and verify current ownership and pending work. Neither diagnostic
   issues a backfill, changes a cursor or certifies unlisted runs. The paired
   fixture did not perform recovery or exercise concurrent source changes.

### Isolated backfill and repeat import

[Run 53008313065](https://github.com/auenkr/temporal-rs/actions/runs/53008313065)
at a25e3af69 passed Go → Go, Go → Rust, Rust → Go and Rust → Rust History
with Go Frontends on disposable PostgreSQL. Use only `reader_backfill=true`
in `history-tiered-ack.yml` for this comparison. The default remains off.
The fixture first required the same missing ranges and matching newer
control as the read-only check. Only the fixture invokes write APIs.

1. For each missing run, use the original namespace UUID and explicit
   workflow and run IDs. Fetch one complete Admin
   `GetWorkflowExecutionRawHistoryV2` page through the independent exclusive
   source boundary. Require a version history and compare the decoded
   batches with the source local history before staging.
2. Pass the original batches and version history to destination Admin
   `ImportWorkflowExecution`. Carry the returned token between batches.
   Commit with an empty batch list and require an empty response token.
3. Read both clusters locally and run the offline continuity comparison
   again. Repeat the entire export, stage and commit sequence from scratch.
   Require both imports and the untouched post-reader control to retain
   the same execution, current pointer, tree and history node xmin values.

Both passes restored exact histories. The open run retained node 1 and
the terminated run retained nodes 1 and 3. Repeating import added no rows
and rewrote none of the checked records. No service change was needed.

The open run had an unstarted workflow task and no subsequent mutations.
This evidence concerns history import only. It does not establish worker
resumption, external effect safety, fork repair, concurrent writes,
multi-page or archived exports, or recovery from interruption during staging.
No reader was advanced manually and the diagnostic remains offline.

## Interrupted Admin import with a retained token

[Actions 53009875537](https://github.com/auenkr/temporal-rs/actions/runs/53009875537)
at `1c72957b3` passed Go → Go, Go → Rust, Rust → Go and Rust → Rust
with `reader_resume=true`. The disposable fixture kills standby History
after the first successful ImportWorkflowExecution response for each run.
This places the interruption before commit for the open run and before the
termination batch for the closed run. Each restart uses the same binary
and database. A local read of the post-reader control confirms readiness.

The tree and single node 1 retained their PostgreSQL xmin across SIGKILL,
restart and replay of the first batch with the saved token. Execution and
current rows remained absent. Local workflow history stayed unavailable
at each live checkpoint. The client continued with the token returned by
replay, staged any remaining batch and committed with an empty batch list.
Both histories then matched the source, and a complete second import left
all checked row versions unchanged. The offline continuity check passed
after both imports. No service or diagnostic changes were needed.

This covers receiver loss between acknowledged requests while the client
retains the token. Lost responses, interruption within a write
and switching receiver implementations mid-import remain unverified.

## Lost staging token and fresh source export

[Actions 53011161209](https://github.com/auenkr/temporal-rs/actions/runs/53011161209)
at `164aabbc1` passed all four Go/Rust source and receiver combinations
with `reader_token_loss=true`. After the first acknowledged batch and
receiver restart, the fixture discards the token, exports the unchanged
source again with GetWorkflowExecutionRawHistoryV2 and starts a fresh
ImportWorkflowExecution without a token. It uses the new token for any
remaining batch and the empty commit.

Both implementations left the original staged branch and node 1 intact.
Fresh staging created a second branch with its own node 1. At that point
the local history read still failed and execution and current rows were
absent. After commit, the open and terminated histories each matched the
source exactly. The replacement branches contained nodes 1 and 1,3
respectively. Repeating the complete import changed no checked row versions
or branch IDs. The offline diagnostic stayed read-only and passed both times.

Retaining the token avoids the extra physical branch. The abandoned rows
remained through the final check. This test establishes neither eventual
cleanup nor safe manual deletion. It covers a single lost staging token
with a stable source and no concurrent writer or ambiguous commit.

## Scanner cleanup depends on run existence

[Actions 53012630822](https://github.com/auenkr/temporal-rs/actions/runs/53012630822)
at `8e7761d22` passed with a Go source, Go or Rust standby History and the
pinned Go worker. The `reader_scanner` fixture starts one instance of the
registered history scanner workflow in the disposable standby system
namespace. Only that standby uses zero minimum age and disabled retention
verification. Each scan reported seven successes, zero errors and zero
skips. The fixture only reads SQL and leaves deletion to the worker.

* Before publication, the abandoned tree and node disappeared. Execution,
  current, tree and node counts were all zero before fresh source import.
  The recovered terminated history then contained nodes 1 and 3.
* After publication, the recovered open run retained both its abandoned
  and live branches. Execution, current, tree and node row versions were
  identical before scanning and after repeat import. Both public histories
  and the post-reader control matched the source.

Pinned Go `service/worker/scanner/history/scavenger.go` filters by fork
age and calls DescribeMutableState for the run. Missing run or namespace
permits branch cleanup. A successful lookup protects the run's branches
from this missing-state path even if one is no longer referenced.
The normal minimum age is 60 days. This accelerated scan does not establish
wall-clock scheduling, cleanup after retention, a Rust scanner worker,
or eventual reclamation of an extra branch while the run exists.
Keep staging tokens where possible. An age threshold alone cannot
distinguish an abandoned unpublished import from one still in progress.

## Rust scanner parity for branches sharing a run

[Actions 53013947472](https://github.com/auenkr/temporal-rs/actions/runs/53013947472)
at `c9da72792` used `scanner.yml` with `staging_only=true`. Each scanner
activity ran once in its own disposable PostgreSQL job with a Go workflow.
The isolated inventory mirrored real tree and branch IDs for a running and
a terminated workflow. Each had a synthetic staged sibling with the same
cleanup key. Two more age-eligible branches represented unpublished runs.
Both workers consulted real Go History mutable state. Neither job ran
manual deletion or inventory reset.

Both activities removed the two missing-run branches and kept all four
branches associated with existing runs. The exact 107 surviving branch IDs
matched in both inventory tables per trial. Workflow histories and statuses
were unchanged. Both reported six successes (two removals and four retained
branches), two expected errors for malformed metadata and invalid namespace,
101 age skips and two pages.

Retention here is deliberate at run granularity. Go's `Scavenger.handleTask`
and Rust's `inspect` in `rust/crates/temporal-worker/src/scanner/history.rs`
accept a successful mutable-state lookup without testing membership in the
run's version histories. Only typed missing-run or missing-namespace errors
authorize orphan removal. Closing a run alone does not qualify it.

The prior Go-worker trial exercised actual interrupted imports. This trial
uses the guarded Rust scanner example and a separate SQL inventory with
synthetic nodes. It verifies the scanner decision and preserves the server
database boundary. It does not enable production registration or establish
eventual reclamation via the separate retention mechanism.

## Reclamation after workflow retention

[Actions 53015209580](https://github.com/auenkr/temporal-rs/actions/runs/53015209580)
at `b1e13b725` extended `scanner.yml` staging_only with a second scan.
The disposable Go cluster registered a separate local namespace with
30-second retention using the existing retention fixture settings. The
scanner workflows stayed in their original long-lived namespace.

The first scan preserved both branches for each existing run. Following
normal termination, DescribeWorkflowExecution returned typed NotFound
after 31.30 seconds in the Go activity job and 30.33 seconds in the Rust
activity job. Both expired branch IDs were still represented in the
isolated inventory before rescan. Both scanners then reclaimed the
published and abandoned siblings for the expired run. Exactly 105 expected
IDs survived in each table, down from 107. The running workflow kept both
branches, running status and identical history. Each second pass reported
four successes, two intentional invalid-record errors and 101 age skips.

This demonstrates cleanup on the next eligible scan after mutable state
disappears. Go History performed actual retention. The scanners operated
on separate disposable inventories with synthetic nodes and already-aged
branch metadata. There was no manual deletion, clock change or modification
of persisted workflow timestamps. The result does not measure production
scan latency, Rust History retention timers or cleanup of younger branches.

## Imported execution retention with Go and Rust History

[Actions 53016377713](https://github.com/auenkr/temporal-rs/actions/runs/53016377713)
at `a9167a4a9` passed all four History × scanner activity pairings using
`scanner.yml` with `imported_only=true`. Each disposable PostgreSQL cluster
exported its own running and terminated workflows, then staged and committed
the raw batches under fresh workflow and run IDs through History RPCs.
Both imported histories matched the originals.

With 30-second global namespace retention and one-second jitter, each
terminated import had exactly one persisted DeleteHistoryEvent timer.
Measured from the last event, delays were 30.453 and 30.634 seconds for Go,
30.271 and 30.555 seconds for Rust. Running imports had no deletion timer.
After NotFound, the cluster had no execution, current pointer, published
tree or nodes for the expired import. The running import retained all four
records, running status and unchanged history.

The separate scanner inventories retained both expired siblings until
rescan. Both activity implementations then removed them and preserved
the live pair, with exactly 105 surviving IDs per table. No service
divergence appeared. This covers same-cluster raw imports before their
deadline, with accelerated retention and pre-aged inventory records.
It does not establish behavior for imports already past deadline,
archival, or production scanner scheduling. No manual deletion was used.

## Reimport after the original retention deadline

[Actions 53017821942](https://github.com/auenkr/temporal-rs/actions/runs/53017821942)
at `f649fbf4d` passed all four Go/Rust History and scanner pairings.
The disposable imported_only fixture retained the raw batches before
expiry. After normal removal and at least 33 seconds from close (30 seconds
retention plus up to one second jitter), it imported the same execution
twice, waiting for reclamation between commits.

Each fresh stage applied events. Repeating the batch with its token returned
EventsApplied=false and kept one tree, one node per batch and no published
execution or current row. Each commit produced an observed branch-specific
deletion timer due within one second of the commit request. All eight
passes reached NotFound and zero execution, current, tree and node rows
within 1.05 seconds. Neither implementation granted a fresh retention period.

Go's first passes were gone by the first Describe call. Both Go second
passes and all Rust passes briefly returned terminated status. Callers
cannot rely on immediate invisibility or on a guaranteed read window.
The measured timing is fixture evidence, not a service deadline.
Running history stayed unchanged across both passes. Both scanners then
removed the expired inventory siblings and preserved the live pair.
The scanner inventory remains separate from the real History timer store.
This covers serial replay with saved raw history, excluding concurrent
imports, archival and ambiguous commit responses.

## Source growth during multi-cluster backfill

[Actions 53020566536](https://github.com/auenkr/temporal-rs/actions/runs/53020566536)
at `3b4b9547c` passed all four Go/Rust History pairings with
`reader_growth=true`. The disposable fixture signals the active run after
Admin stages events 1–2 on standby, while execution and current rows are
still absent. It finishes the bounded import, checks the original prefix
and source next_event_id 4, waits for durable reader progress past the
sampled shard cutoff and re-exports through the new boundary.

Every standby already exposed exactly one signal at event 3 before the
refreshed import. Both full comparisons passed the offline diagnostic.
Repeat import preserved execution, current, tree and node row versions.
The terminated run and post-reader control also matched their sources.

[First probe](https://github.com/auenkr/temporal-rs/actions/runs/53019425663)
assumed one physical tree. Go → Go retained an additional prefix-only
branch. The passing run reproduced it before refresh and verified both
prefixes decoded to the original events, only one branch held node 3,
and replay left both intact. The other pairings observed one tree.
This race does not guarantee a particular physical branch count.
No cleanup or service change was needed for logical continuity.

Coverage is one signal with native replication active and a stable source
afterward. A stalled stream needing suffix repair, continuous writes and
failover during import remain unverified. The diagnostic stays read-only.

## Bounded writes through a stalled replication stream

[First run](https://github.com/auenkr/temporal-rs/actions/runs/53021996860)
passed with both Go receivers. Both Rust receivers returned Invalid import
token at the suffix commit. Replaying the initial batch of a persisted run
can resume on its existing branch. Appending then advances the version
endpoint in place, so comparing entire untrimmed histories rejected a
legitimate extension.

At `d2741d2c1` Rust also accepts a strictly longer current branch when
the original size, branch count and current index match and the entire
inventory truncated to the persisted endpoint equals the stored inventory.
This comparison includes physical tokens, sibling histories and versions.
The existing fork and record-version paths remain in place.

[Focused Actions 53023167475](https://github.com/auenkr/temporal-rs/actions/runs/53023167475)
passed all four History pairings with `reader_stall=true`. A disposable
loopback relay held shard 1 delivery at task 1048605 with durable next
1048603. Two signals arrived during initial staging and two during the
next bounded export's import. Admin advanced the standby from two to four
events while the source reached six. A fifth signal followed release.
Each request was sent twice with its original request ID. Native replication
passed cutoff 1048617 and produced exactly seven events in order before
the final replay. Reimport preserved execution, current, tree and node
versions. Both offline continuity checks passed without diagnostic changes.

The fixture uses bounded interleaved writes, a held stream and available
Admin APIs. It does not cover unbounded traffic, failover, or simultaneous
independent importers.

## Standby shard takeover before same-branch commit

[Actions 53024688958](https://github.com/auenkr/temporal-rs/actions/runs/53024688958)
at `ec3782ffc` passed the disposable `reader_owner=true` comparison.
The standby History process was killed after staging nodes 3 and 4 on
the original branch, while the execution still had next_event_id 3.
Native delivery remained paused. Go → Go, Rust → Rust, Go → Rust and
Rust → Go each acquired shard 1 with a distinct PID and range 1 → 2.
The original commit token worked on every replacement.

Both Rust replacements also rejected a copy carrying an unrelated branch
ID in the same tree with InvalidArgument. The execution, current pointer,
tree and staged node row versions survived takeover and rejection intact.
The conflicting input was tested only against Rust. Go provided the
successful commit and replay baseline.

After release the reader passed 1048617. All four jobs recovered exactly
five ordered signals in seven events, preserved both controls and passed
duplicate import and offline continuity checks. The diagnostic remains
read-only. This covers standby process replacement between acknowledged
staging and commit, excluding namespace failover and concurrent owners.

## Namespace failover before suffix commit

[Actions 53026022625](https://github.com/auenkr/temporal-rs/actions/runs/53026022625)
at `84855bab6` passed all four Go/Rust History pairings with
`reader_failover=true`. The disposable fixture changed the namespace owner
from active (version 1) to standby (version 2) after staging the suffix
and before commit. Both clusters reported the same namespace ID and new
owner. With XDC forwarding disabled, the former owner returned the expected
NamespaceNotActive detail for a write to the real execution. Rust targets
also rejected a conflicting physical branch. The original two events
remained visible until commit.

The new owner committed through event 4 while stream delivery was held.
After release the forward reader passed task 1048614 and both histories
matched through event 6. The new owner's fifth signal produced event 7
at version 2 and replicated back to the former owner. Each signal request
was issued twice with the same ID. Both clusters had exactly the five
ordered signals. Repeat Admin import preserved checked row versions and
both offline continuity checks passed.

This exercises one planned ownership change with a bounded stalled stream.
The conflicting-branch check is Rust-only. Reverse delivery was verified
by local history equality, without measuring a reverse reader checkpoint.
No service, forwarding guard or offline diagnostic change was needed.

## Durable reverse progress across cold restart

[Actions 53027381381](https://github.com/auenkr/temporal-rs/actions/runs/53027381381)
at `1a9d38b82` passed all four History combinations with
`reader_reverse=true`. Read the promoted cluster's persisted shard 1,
queue 3, reader `1<<32|1` and validate the durable minimum across scopes.
Event 7 had task 1048593 and the first persisted next was 1048594.

With the former owner's History process stopped, two more version-2
signals created tasks 1048596 and 1048599 for events 8 and 9. Restarting
the sender alone preserved progress without passing the first pending
task. After receiver restart all four jobs reached next 2097152. The
check requires passing the last task, independent of the size of the
task ID jump. Exact history comparisons and unchanged prefix node xmin
independently ruled out skipped events and duplicate persisted history.

Both clusters ended with nine events and seven ordered signals despite
each signal request being issued twice. The former owner still rejected
local writes. Repeat import preserved the checked records and the offline
diagnostic remained read-only. This covers same-binary History restarts
with persistent PostgreSQL. It does not count transport retransmissions
or test simultaneous database loss.

## Lost reverse acknowledgment after namespace promotion

[Actions 53028686935](https://github.com/auenkr/temporal-rs/actions/runs/53028686935)
at `fff04be76` passed all four Go/Rust History pairings with
`reader_ack_loss=true`. The disposable reverse relay withheld ACK 1048594
for task 1048593 on stream 1. Before closing that stream, the fixture
confirmed that the sender's persisted reader had not passed the task and
that the former owner had already committed through event 7.

Stream 2 delivered the same task ID, priority and protobuf History task
attributes. The replacement ACK and persisted next both reached 1048594.
Execution, current pointer, tree and six node row versions on the receiver
were identical across retransmission. The later cold restart with two
pending tasks still reached 2097152, with exactly seven ordered signals in
nine events. The former owner rejected local writes and duplicate Admin
import preserved the checked records.

This verifies one lost covering ACK followed by reconnect and a separate
restart. It does not measure repeated loss or external worker effects.
The offline diagnostic and service implementations were unchanged.

## Two lost reverse ACKs and observable Worker effects

[Actions 53029951630](https://github.com/auenkr/temporal-rs/actions/runs/53029951630)
at `2c763ac1e` passed all four Go/Rust History pairings with
`reader_effect=true`. The relay dropped ACK 1048594 on streams 1 and 2.
The same task ID, priority and History attributes appeared on three streams.
Stream 3 restored durable progress without rewriting receiver rows.
Both later pending tasks survived restart. The former owner rejected
local writes and both histories matched through all seven signals.

After recovery and Admin replay, an isolated Go SDK Worker consumed the
seven signals on the promoted cluster. Each local activity appended to a
synced file and atomically claimed a file keyed by run ID and operation.
The control appended once and produced one claim. A second activity failed
deliberately after writing on attempt 1, then succeeded on attempt 2.
It appended twice while the claim retained the first value. Both clusters
recorded two local activity markers and one workflow completion. SDK replay
left the exact three-line log and both original claims intact.

The retry caused the additional append. Transport retransmission alone
produced no duplicate published events. The Worker started after recovery,
so this does not cover in-flight activity handoff or remote side effects.
The fixture uses disposable runner storage. No service changes were needed.

## In-flight activity across promotion and repeated completion ACK loss

[Actions 53033433657](https://github.com/auenkr/temporal-rs/actions/runs/53033433657)
at `c6ea71c65` passed all four History pairings with `reader_inflight=true`.
An additional shard-1 workflow used real activity polling and completion
RPCs. Both databases held the started attempt and heartbeat before namespace
promotion. The poller recorded an effect and reported failure through the
new owner using the original token. Attempt 2 retained the heartbeat.
Attempt 1 completion returned NotFound while attempt 2 was running. Both
tokens returned NotFound after completion retransmission.

The relay dropped two ACKs covering the actual completion task. Three
deliveries left the receiver's row versions unchanged. Both histories
retained eight events with one version-2 completion for schedule 5,
attempt 2 and the expected result, followed by one workflow task schedule.
The fixture checked again after restart. The two attempts appended twice
but the run/activity key kept only attempt 1's claim. The separate SDK
Worker control and replay passed too. Effects are synced runner files.

**Timing remains different.** Both promoted Go owners started the retry
about 34.995 seconds before its scheduled time. Both promoted Rust owners
started about 7 ms after it. See history-activity-inactive.md for earlier
observations of stale transfer dispatch with default stamps. This fixture
does not establish the cause or require equal retry timing.

The first probe assumed three nodes. Both implementations persisted nodes
1, 3, 4 and 6. The second probe encountered an empty poll on promotion.
The final fixture requires the exact four boundaries and permits up to
three polls within 90 seconds, validating the first actual delivery.

## Why the promoted owner can start attempt 2 early

[Actions 53034914592](https://github.com/auenkr/temporal-rs/actions/runs/53034914592)
at `632d2b580` isolated dispatch with `reader_timing=true`. All four
disposable jobs used Go on the original owner and Go Matching on both
sides. Only promoted History and system.enableActivityRetryStampIncrement
varied. Matching was left unpolled until an eligible task was persisted.

| Promoted History | Retry stamp | Matching before failure | Eligible creation vs due | Start vs due |
|---|---:|---|---:|---:|
| Go | 0 | stamp 0 | −36.898 s | −34.868 s |
| Rust | 0 | none | +23 ms | +357 ms |
| Go | 1 | stamp 0 | +3 ms | +438 ms |
| Rust | 1 | none | +271 ms | +872 ms |

The runner bracketed PostgreSQL clock samples and the failure RPC. In
every job the stored schedule minus 35 seconds fell inside the RPC window.
Exactly one attempt-2 retry timer matched the activity and stamp, with
visibility 74–541 microseconds after the schedule. Poll responses carried
the same schedule. The roughly 35-second difference came from dispatch.

With default stamps Go Matching already had the same queue entry about
1.90 seconds before failure, while attempt 1 was started. Once failure
cleared the started state, the entry still matched scheduled event 5
and stamp 0. It could start attempt 2 before the timer fired. The Go
increment control also had that old entry, but attempt 2 required stamp
1 and started only after a new entry appeared. Task IDs are partition
local. Compare creation time and stamp as well as the ID.

Pinned Go transfer_queue_active_task_executor.go processActivityTask
checks stamp, pause, session binding and version without requiring an
empty started ID. Its pushActivity passes scheduled event and stamp to
Matching. recordactivitytaskstarted checks started state and stamp when
the poll is served. Rust engine/activity.rs prepare_activity_transfer
also requires an empty started ID before dispatch. Both Rust trials
showed no prior matching entry. This explains the observed path without
establishing which transfer queue pass ran. Earlier races documented in
history-activity-inactive.md can still produce early starts on either side.

Keep the Rust started-state guard and timer checks. Do not manufacture
an early retry to match one scheduling race. Mixed deployments cannot
assume default backoff prevents every early start around promotion.
Incrementing stamps on the failure-handling owner invalidated the old
task in this control. No production setting or service code changed.
All four jobs preserved stale completion rejection, single committed
completion and the keyed effect across repeated reverse ACK loss.

## Mixed History promotion with a queued transfer

Use history-tiered-ack.yml with reader_queued_swap=true. The default
runs both directions sequentially. Select initial_sender=rust or go for
one direction. These disposable namespace promotions keep Go Matching
and Frontend fixed. Before failure the probe requires a durable stamp-0
Matching entry for the started activity. It reuses an existing transfer
or adds one through standby Matching to reproduce the race. In this mode
created_offset describes the stale entry. Polling begins immediately
after checking persistence, without waiting for the new transfer.

| History promotion | Stale creation vs due | Timer vs due | Attempt 2 start vs due | Delivery vs due |
| --- | ---: | ---: | ---: | ---: |
| [Go → Rust](https://github.com/auenkr/temporal-rs/actions/runs/53036329970/job/164224787609) | −35.044 s | +104 µs | +5.583 ms | +13.156 ms |
| [Rust → Go](https://github.com/auenkr/temporal-rs/actions/runs/53038256347) | −37.159 s | +686 µs | +3.278 ms | +9.172 ms |

Both persisted the failure RPC time plus 35 seconds and one retry timer
for event 5, attempt 2, stamp 1. Database clocks fell within the runner
sample window. The initial Rust → Go job also met timing but hit a refused
History connection in the later ownership probe. After reverse restart,
wait for a successful former-owner history read before requiring the
typed NamespaceNotActive rejection. A durable checkpoint alone cannot
prove Frontend has reconnected.

For this handoff, enable system.enableActivityRetryStampIncrement on
both potential owners before failure. Confirm replicated started state
and heartbeat, fence the former owner, and check the new stamp and timer
before relying on backoff. Retain worker idempotency keyed by run and
activity across attempts. Both workers recorded a call, while the keyed
effect occurred once. Stale tokens were rejected and both histories
retained one completion after repeated reverse ACK loss and restart.
This covers sequential promotion with Go Matching only. It does not
establish concurrent ownership safety or exactly-once external effects.
Service defaults and Rust timing checks remain unchanged.

## Offline retry stamp prerequisite

Before handing off retryable activities, use the existing reader snapshot
plus separate, current file-based dynamic configuration exports from the
source and destination History owners, in that order.

```sh
evals reader-readiness --retry-stamps source.yaml destination.yaml < snapshot.json
```

Check the exit status. The reader JSON array on stdout is unchanged.
Stderr identifies each owner and system.enableActivityRetryStampIncrement.
The combined check exits zero only for caught-up readers and two enabled
settings. Reader lag still blocks even if both owners enable increments.
Without the flag the command still checks readers alone.

Use one global YAML boolean in each export, for example

```yaml
system.enableActivityRetryStampIncrement:
  - value: true
```

An absent key in a valid mapping uses the unsafe false default. Explicit
false is also unsafe. An unreadable file, empty export, invalid YAML,
multiple documents, duplicate settings, competing entries, constrained
values and quoted booleans give unknown status and block the handoff.
Supply fresh exports and resolve ambiguity before proceeding. Empty
constraints and lowercase keys are supported. The check reads files
only and does not apply settings or verify that a process loaded them.
Confirm both owners have the intended effective configuration before
failure. Continue to require heartbeat continuity, ownership fencing,
deadline checks and idempotent worker effects.

For focused verification use history-readiness.yml with offline_stamps=true.
The shared absent, disabled, enabled and lowercase global fixtures exercise
pinned Go and Rust dynamic configuration collections without starting any
services. Reader tests also cover missing files, mixed settings, ambiguous
exports, unchanged stdout and lag.

[Actions 53039533558](https://github.com/auenkr/temporal-rs/actions/runs/53039533558) passed both Go tests and the Rust fixture test at e26384689. Both live jobs were skipped.

## Reader check before sequential activity handoff

At eb188ee03, [Actions 53040448258](https://github.com/auenkr/temporal-rs/actions/runs/53040448258)
passed all three sequential jobs. Use history-tiered-ack.yml with
reader_queued_swap=true and initial_sender=both for the negative control
and both mixed directions. Selecting one sender skips the control.

The fixture passes the caught-up snapshot to the same --retry-stamps
command before continuity verification and activity setup. It uses each
cluster's last DYNAMIC_CONFIG_FILE_PATH assignment so a standby override
takes precedence. This check runs once outside the reader wait. The
Go control enabled only the source and omitted the destination key.
It exited with the expected unsafe default-false diagnostic before
beginHandoff or namespace promotion. No unsafe swap was attempted.

Both mixed jobs accepted separate enabled exports. That establishes file
contents only. Independent runtime evidence came from the promoted owner
handling failure with a durable stamp-0 Matching task already present.

| Handoff | Retry timer minus due | Attempt 2 start minus due | Delivery minus due |
| --- | ---: | ---: | ---: |
| Go → Rust | +913 µs | +7.398 ms | +17.214 ms |
| Rust → Go | +479 µs | +2.924 ms | +9.942 ms |

Each promoted implementation persisted stamp 1 and one retry timer for
the 35-second deadline. Both rejected stale tokens and retained one
committed completion and one keyed effect across two worker calls.
This observes the failure-handling owner in each direction. It cannot
attest to later config reloads or replace continuity and fencing checks.
The fixture cutoff of 1 only tests reader presence and progress. Supply
independent cutover boundaries when using the offline command.

## Rollback while attempt 2 is pending

Use history-activity-failover-start.yml with probe=rollback. This selects
only the two sequential mixed History jobs with Go Matching and incrementing
stamps on both owners. [Actions 53043484509](https://github.com/auenkr/temporal-rs/actions/runs/53043484509)
passed at acf08f3c4. The earlier build stopped at vet before any handoff.

The original owner started and heartbeated attempt 1. After namespace
promotion to version 2, the temporary owner failed that token with a
stamp-0 task in its Matching queue. Both databases had to agree on the
pending attempt, heartbeat payload, failure, stamp 1 and 35-second retry
deadline before and after rollback. Each move required namespace agreement
and rejection by the displaced owner on all four shards before proceeding.

| History sequence | Time left at version 11 | Start after due | Delivery after due |
| --- | ---: | ---: | ---: |
| Go → Rust → Go | 32.863 s | 2.670 ms | 6.264 ms |
| Rust → Go → Rust | 33.899 s | 6.515 ms | 13.386 ms |

The original owner returned the heartbeat on attempt 2, rejected the old
completion while running and rejected both tokens after completion. Both
histories agreed on one version-11 completion. Two worker calls produced
one claim keyed by run and activity. The stale queue timestamp belongs to
the temporary owner's Matching service. It does not establish that the
returning owner had a stale task in its own queue. This probe uses fixed
fixture settings and does not exercise concurrent owners or live reload.

### Fixed Rust Matching during rollback

Select `probe=rollback` and `rollback_matching=rust` in the same workflow.
The default remains Go. [Actions 53044694467](https://github.com/auenkr/temporal-rs/actions/runs/53044694467)
at `64318913f` ran only the following two cases sequentially. Both clusters
launched Rust Matching once per case without a restart or crash injection.

| History sequence | Peer mode | Time left at version 11 | Start after due | Delivery after due |
| --- | --- | ---: | ---: | ---: |
| Go → Rust → Go | matching_both | 32.859 s | 4.503 ms | 12.878 ms |
| Rust → Go → Rust | both_matching | 32.913 s | 8.462 ms | 14.938 ms |

Both preserved the 35-second deadline and heartbeat across rollback.
The stamp-1 retry timer was within 1 ms of the persisted deadline. Both
rejected the superseded completion while attempt 2 ran and rejected both
tokens after completion. Each pair of histories agreed on one completion,
and two worker calls retained one keyed claim. These observations cover
incrementing stamps and the temporary owner's stale queue only.

### Retry deadline during a History outage

Run `history-activity-failover-start.yml` with `probe=rollback`,
`rollback_matching=rust` and `rollback_overdue=true`. The outage is opt-in.
[Actions 53045793030](https://github.com/auenkr/temporal-rs/actions/runs/53045793030)
passed both directions sequentially at `15848dd60` with stable Rust Matching.

The namespace still named the temporary owner at version 2. Its isolated
History process had exited more than 34 seconds before the deadline.
Two seconds after expiry its database still held the unstarted stamp-1
retry with the original deadline. The original History owner still rejected
a same-shard write. Only then did the fixture request rollback. Both clusters
observed version 11 before the former owner restarted as passive.

| History sequence | Final ownership check after due | Delivery after due |
| --- | ---: | ---: |
| Go → Rust → Go | 6.065 s | 6.074 s |
| Rust → Go → Rust | 5.106 s | 5.119 s |

Polling began after all four shard checks and a second comparison of pending
state. These offsets include the intentional wait and ownership checks, so
they cannot establish timer dispatch latency. Both deliveries carried the
original heartbeat. Both runs rejected stale completions, converged on one
version-11 completion and retained one keyed effect across two worker calls.

### Retry and schedule-to-close both expire during rollback

Use `probe=rollback`, `rollback_matching=rust`, `rollback_expired=true`
in `history-activity-failover-start.yml`. This implies the overdue outage.
The first attempt fails before the 55-second schedule-to-close budget
expires, leaving room for a 35-second retry. Compute the outer deadline
from persisted FirstScheduledTime, not the rescheduled attempt timestamp.
Keep temporary History stopped through both deadlines and wait two more
seconds before requesting version 11. Matching stays up on both clusters.

[Actions 53048153780](https://github.com/auenkr/temporal-rs/actions/runs/53048153780)
passed at `5e3ffa75d`. Returning Go History recorded the terminal timeout
3.058 seconds after the outer deadline and returning Rust History did so
2.390 seconds after it. Both histories converged on seven events including
event 6 ScheduleToClose with retry state Timeout, scheduled ID 5, no started
ID, the last heartbeat and the original failure cause. Event 7 scheduled
the workflow task. Both rejected the stale completion with NotFound.

The returning owner delivered no activity token over an eight-second poll
window. Only the initial worker call and keyed claim existed. The first
run exposed a fixture issue when an empty poll left too little time for
another Frontend RPC. Use the existing two-second RPC margin beyond the
observation window. No service change was needed.

### Cancellation committed during backoff before rollback

Use `probe=rollback`, `rollback_cancel=true` and `rollback_matching=rust`
in `history-activity-failover-start.yml`. Leave both outage options off.
[Actions 53049496654](https://github.com/auenkr/temporal-rs/actions/runs/53049496654)
passed both mixed directions at `bfb001ddc` with stable Rust Matching and
incrementing retry stamps. The version-2 owner failed the first attempt,
waited for the pending retry to replicate, then handled a workflow command
to cancel scheduled event 5. The workflow stayed open.

Pinned Go's handleCommandRequestCancelActivity cancels immediately when
the started ID is empty. Both implementations recorded cancel request 10
linked to workflow task completion 9, cancellation 11 with started ID 0,
request ID 10, worker identity and `ACTIVITY_ID_NOT_STARTED` details, then
workflow task scheduled 12. The complete history replicated before rollback
and remained identical on both clusters after the original retry deadline.

Go → Rust → Go returned ownership with 30.802 seconds remaining and
finished checks 9.015 seconds past due. Rust → Go → Rust returned with
32.853 seconds remaining and finished 9.047 seconds past due. The original
token returned NotFound on both sides of rollback. Polling the returning
owner through at least eight seconds past due yielded no late task. Only
the initial call and keyed claim remained, with zero activity completions.

### Running activity cancellation across promotion and restart

Use `probe=rollback`, `running_cancel=true` and `rollback_matching=rust`
in `history-activity-failover-start.yml`, leaving outage and backoff
cancellation options off. This case uses the shared ownership fixture for
one promotion, followed by a same-implementation restart of the new owner.
[Actions 53050834472](https://github.com/auenkr/temporal-rs/actions/runs/53050834472)
passed Go → Rust and Rust → Go sequentially at `b8f74e60a`. Rust Matching
stayed running on both clusters.

Both databases showed attempt 1 started, the original heartbeat and
cancel request 10 before promotion. After all four shards confirmed
ownership, the first heartbeat with the original token returned
CancelRequested. The worker acknowledged cancellation with run-specific
details. Pinned Go materializes the transient start when recording the
terminal event. Both implementations produced start 11 for scheduled
event 5, cancellation 12 linked to request 10 and start 11 with the worker
identity and exact details, then workflow task scheduled 13.

The complete history replicated before shutdown and matched after restart.
Stale completion returned NotFound before and after restarting History.
Only the original worker call and keyed claim remained. This case restarts
after the worker acknowledgment, not while cancellation is pending.

### Restart between cancellation heartbeat and worker acknowledgment

Use `probe=rollback`, `rollback_matching=rust` and `pending_cancel_restart=true`
in `history-activity-failover-start.yml`. This selects one restart of the
promoted History process after the first heartbeat reports cancellation.
Both directions kept Matching running and retained the original task token.

In [Actions 53051720416](https://github.com/auenkr/temporal-rs/actions/runs/53051720416)
both restarted owners returned CancelRequested on the repeat heartbeat.
Both accepted the immediate worker acknowledgment and recorded the correct
13 events locally, but both passive histories still ended at request 10
after 90 seconds. This affected pinned Go and Rust alike.

[Actions 53052882410](https://github.com/auenkr/temporal-rs/actions/runs/53052882410)
passed at `85e77a2c5` after adding a fresh reverse replication acknowledgment
check on all four shards between the repeat heartbeat and terminal write.
Both pre-restart shard-1 cursor probes reported unsupported scope layout,
so neither established a durable cursor. The exact cause of the earlier
replication miss remains unproven. Local heartbeat readiness alone did
not guarantee replication readiness in these runs.

The ten pending events were identical across restart and repeat heartbeat.
Both clusters then agreed on one cancellation linked to request 10 and
start 11, including the worker identity and run-specific payload. The stale
completion returned NotFound without changing history or the keyed claim.
Immediate acknowledgment without the replication wait remains uncovered
by the passing case. No service or configuration defaults changed.

## Terminal cancellation before reverse stream recovery

Focused Actions run [53054467701](https://github.com/auenkr/temporal-rs/actions/runs/53054467701)
at `b91d618ca` (`probe=rollback`, `rollback_matching=rust`,
`cancellation_stream=compare`) failed all three immediate controls and
passed all three ready jobs. History was pinned Go → Go, Go → Rust and
Rust → Go, sequentially, with Rust Matching held stable. The opt-in relay
disconnects reverse shard 1 before promoted History restart. All six
pre-restart shard records lacked the replication queue, not merely a
recognizable reader scope. The repeat heartbeat still saw cancellation.

Immediate holds reconnect until the terminal write is durable. The version-2
task for events [11,14) was 2097159, 2097159 and 2097158 respectively.
Both the first recovered stream and a forced reconnect acknowledged 2097160
without forwarding that task. After a further 45-second bounded wait the
persisted cursor was also 2097160 and passive history still ended at 10 in
each case. This is a skipped task, not just delayed application. It is
consistent with pinned Go `stream_sender.go` `catchupBeginWatermark`
starting at the end without a reader; it is not a Rust-only divergence.

Ready releases the stream and waits for fresh reverse ACKs on all four
shards after restart **before** the worker acknowledges cancellation.
Each job forwarded task 2097159 once, reached 13 passive events and
retained that count across forced reconnect, with exact history and stale
completion checks intact. A persisted queue was still absent at the two
ready checkpoints. This is evidence for a live pre-write barrier, not a
durability guarantee or a repair for an already skipped task. Use `ready`
or `immediate` to isolate one arm; `off` remains the default. No service
change or fixed readiness delay was introduced.

## Immediate cancellation with persisted reader initialization

[53056168371](https://github.com/auenkr/temporal-rs/actions/runs/53056168371)
at `88aab9484` used `probe=rollback`, `rollback_matching=rust` and
`cancellation_stream=prevention`. Both arms kept reverse shard 1 disconnected
through the worker acknowledgment and durable terminal write. No caller
wait for replication. The relay logs raw sender frames and receiver ACKs
before forwarding them unchanged, bypassing all fault transformations.

All three stock controls failed strict completeness. With no persisted
replication queue at restart, the **first service frame** advertised exclusive
2097160 with zero tasks, before the receiver returned 2097160. Task 2097159
already existed. The relay controlled timing but did not advance the cursor.
Go `StreamSenderImpl.catchupBeginWatermark` returns the current end without
reader state; Rust `handler/replication.rs` initializes missing positions to
`[end(shard.as_ref()); 3]`. Reconnect did not repair the omission.

`cancellation_stream=durable` alone sets `history.shardFirstUpdateInterval`
and `history.shardUpdateMinInterval` to `0s` in the eval config, leaving
batch size unchanged. Go → Go, Go → Rust and Rust → Go persisted cursors
1048576, 1048591 and 1048593 respectively, unchanged across restart before
release. All passed: the frame crossing 2097159 carried the task, and after
forced reconnect each recorded one delivery, 13 passive events and durable
2097160. The paired workflow stays red because stock failures are not masked.
This prevents the missing-reader case when a prior ACK exists; it cannot
bootstrap a never-connected reader or repair skipped history. More frequent
shard writes are an opt-in test tradeoff, not a production default.

## First-use reverse subscription and pre-ACK crash

[53057771850](https://github.com/auenkr/temporal-rs/actions/runs/53057771850)
at `902aa7933` passed Go → Go, Go → Rust and Rust → Go with stable Rust
Matching (`probe=rollback`, `rollback_matching=rust`, `cancellation_stream=bootstrap`).
This is an **eval admission protocol**, scoped to the isolated reverse shard 1
subscription, not a runtime fix or an automatic recovery procedure.

* The workflow creates a subscription marker only on its new standby test
  database and enables the two zero shard update intervals. An uninitialized
  marker plus no shard executions or replication tasks permits first use
  while the fixture withholds workflow admission. Empty tables alone are
  not evidence of a new subscription. Never create this marker to repair
  an existing cluster.
* `evals/cmd/evals/activity_reverse_bootstrap.go` and `replication_backfill.go`
  intercept the first reverse ACK, SIGKILL and reap isolated standby History,
  verify the reader is absent and recheck the empty fixture before relaunch.
  The real service persists the reader through normal ACK handling. The
  fixture validates the cursor and seals the marker before admitting work.
* After promotion and another History restart, cancellation is acknowledged
  immediately with the stream held. The fixture masks the established reader
  **at the admission read**, not by deleting service data. The relay rejects
  reconnect before opening upstream, with passive history still at 10. Only
  restoring access to the real checkpoint permits retry. No synthetic ACK,
  rewind, task injection or manual history delivery is used.
* After a further reconnect, each job saw exactly one reverse history task,
  13 passive events and durable next 3145736. Task IDs were 3145735, 3145735
  and 3145734 respectively. The stock controls remain separate.

No Rust runtime code changed. `rust/crates/temporal-history/src/handler/replication.rs`
still uses the current end when `reader_position` is absent, like pinned Go.
The fixture cannot protect callers bypassing the relay or recover a genuinely
lost checkpoint; without independent proof of a safe cursor, keep admission
closed. The marker is not a general multi-writer fencing mechanism.

## Opt-in Rust required reader (supersedes fixture-only prevention)

Rust History now recognizes `TEMPORAL_HISTORY_REQUIRED_READER` for one
same-numbered source/target shard and one remote initial failover version.
Unset retains stock behavior. `new:1:1` means remote cluster ID 1, shard 1,
**only for a newly provisioned shard**. `shard/context.rs` supplies cursor 1
in the atomic create-if-absent payload, before taking a range or starting
the engine. It never adds a missing reader to an existing row. Subsequent
launches use `existing:1:1` (no seed). Never use `new` to recover a lost
shard row. Invalid or absent required state blocks acquisition. The pinned
reader survives metadata trimming and bounds replication cleanup. This
mode targets canonical single-lane, equal-shard streams, not tiered or
unequal-shard migration. Configure the matching peer explicitly.

`handler/replication.rs` checks the durable owner, range and canonical
cursor on each required stream open, including warm reconnect. An older
persisted cursor can coexist with a newer live ACK under normal throttling;
missing or ahead-of-memory evidence is not permission to start at the end.
This adds a shard read on protected opens, not continuous monitoring of
out-of-band writes. A crash after delivery but before ACK persistence can
still cause replay; this is not a general exactly-once guarantee.

* [53058992515](https://github.com/auenkr/temporal-rs/actions/runs/53058992515)
  (`842334f4c`, `probe=rollback`, `cancellation_stream=runtime`) passed all
  three sequential History pairs with Rust Matching stable. No fixture
  subscription table or admission check. The relay withheld the first
  reverse ACK; after SIGKILL the Rust sender already had cursor 1. Removing
  the reader in the actual shard blob prevented cold acquisition; the eval
  reaped the rejected process and restored the exact original row by CAS.
* [53060062268](https://github.com/auenkr/temporal-rs/actions/runs/53060062268)
  (`21c374fd5`, `runtime-rust`) also removed the durable reader on warm
  reconnect with task 3145735 pending after immediate worker cancellation.
  Rust refused the stream; no delivery or ACK past the task, passive count
  10. After CAS restoration the task crossed once, ACK 3145736, passive
  count 13 across another reconnect. Durable next was still 1 at both ACK
  samples; the final assertion waited for durable advancement past the task.

Only Go → Rust exercised the protected reverse sender, with normal shard
update intervals. Go → Go and Rust → Go are pinned Go sender controls using
zero shard update intervals and ordinary initial ACK readiness; they lack
the pre-ACK seed and missing-reader fence. Stock Go failures above remain
reproducible separately. SQL fault injection and restoration are disposable
eval operations only, not runtime repair or production activation.

## Required readers for unequal shard counts

`TEMPORAL_HISTORY_REQUIRED_READER` also accepts `new:1:all:4` on a two-shard
Rust sender or `new:1:all:2` on a four-shard sender (remote cluster ID 1).
Use `existing` instead of `new` on replacement. Only these two unequal
layouts are accepted in `all` mode. The original numeric single-shard form
and unset behavior are unchanged. Tiered streams remain unsupported here.

History uses `map_shard` to seed each source shard's full reader set in
its creation record. Acquisition validates every mapped cursor on that
shard before engine startup. Stream open checks the configured target count,
mapping, ownership and all durable sibling cursors against their own live
positions. Trimming preserves the set; cleanup cannot pass its slowest
durable reader. This is per-source-shard admission, not a cluster-wide lock.

[53061386460](https://github.com/auenkr/temporal-rs/actions/runs/53061386460)
at `6f2200a22` passed both `probe=rollback`, `cancellation_stream=mapped`
jobs, Rust sender → pinned Go receiver after promotion, Rust Matching stable.
All four streams withheld their first ACK before killing and reaping History.
Each persisted cursor was 1, with exact reader counts:

* 2→4: 1→{1,3}, 2→{2,4}. Removing 1→3 blocked acquisition and warm
  reconnect for 1→1 even though its own reader remained present.
* 4→2: {1,3}→1, {2,4}→2. Removing 1→1 blocked its source independently
  of the other source serving target 1.

Both immediate worker acknowledgments produced task 3145735. With the
checkpoint missing, passive history stayed at 10 without delivery or ACK
past the task. After exact CAS restoration, both reached 13 events and
ACK 3145736, one delivery on 1→1 and no sibling history. The final check
waited for durable progression after a further reconnect. Only 1→1 carried
workflow history; the other mappings were checked for seeds and isolation.

## Tiered required reader scopes

This supersedes the single-lane restriction above. With an explicit required
reader policy and `history.EnableReplicationTaskTieredProcessing` enabled,
Rust seeds three canonical immediate scopes in the new shard row. Pinned
Go `stream_sender.go` and `replication_reader_group.go:priorityScopeIndex`
order them as `[min(high, low), high, low]`. Required readers reject missing
lanes rather than treating a single scope as proof of both. This is not an
in-place mode migration. Unprotected readers retain the normal fallback.

Acquisition validates the configured scope count, canonical ranges and
predicates, aggregate minimum and range limits. Reconnect bounds each
durable lane by its own live position, not by the slower lane. Cleanup uses
the aggregate minimum. Changing tier mode under a required reader does not
authorize a different layout on reconnect.

[53062600614](https://github.com/auenkr/temporal-rs/actions/runs/53062600614)
at `a9c32d601` passed both `probe=rollback`, `cancellation_stream=tiered`
jobs with Rust History sending to pinned Go after promotion, stable Rust
Matching, no fixture admission gate and normal shard persistence timing.
After killing History before the first reverse ACK, both rows held `[1,1,1]`.
The eval removed the low scope or raised the aggregate above the minimum.
Rust refused cold acquisition and warm reconnect in each case. Between
faults the eval installed valid unequal positions `[1,2,1]` or `[1,1,2]`
below the first allocated task. Acquisition preserved them through the
next restart; these were controlled inputs, not naturally induced lag.

During the warm fault the immediate cancellation was already durable but
passive history stayed at 10 with no delivery or ACK past the task. Restoring
the valid row delivered high task 3145735 once, with 13 events and ACK
3145736 across another reconnect. Final success required the durable minimum
past the task. These equal-shard jobs did not exercise a low-priority payload
or a combined unequal-shard/tiered topology.

## Tiered mapped low History delivery across sender loss

[53063698235](https://github.com/auenkr/temporal-rs/actions/runs/53063698235)
at `b12623e73` passed both `probe=rollback`, `cancellation_stream=tiered-mapped`
jobs (Rust History → pinned Go, 2→4 and 4→2, stable Rust Matching). The
existing runtime policy handled the combination without service changes.
All four mapped readers had `[1,1,1]` before the first ACK. Removing the
low scope on 1→1 blocked cold acquisition and warm reconnect with the
immediate cancellation pending; exact row restoration allowed recovery.

The isolated eval selected LOW by CAS-changing only the priority of the
stored cancellation HistoryV2 task 3145735 (events 11–13) before opening
the stream. This is not evidence that normal cancellations default to LOW.
Rust read and converted the real task; the relay checked LOW on the frame,
task and raw task info. It withheld the first low payload and later low
watermarks crossing it, leaving high frames and Go ACKs unmodified. No
fixture admission gate, synthetic split cursor or injected ACK was used.

Both jobs persisted `[3145730,3145736,3145730]` with passive history still
at 10. After killing and reaping the sender, range 3→4 preserved that split.
The replacement emitted the low payload again; only this transmission
reached Go. A further reconnect showed aggregate ACK 4194304, one delivery,
13 exact events and no sibling History deliveries. Final success required
the durable minimum beyond the task, not just high-lane progress. Payload
traffic was on 1→1; the other mappings checked initialization and isolation.

## Natural migration priority replaces the LOW task rewrite

[53065009136](https://github.com/auenkr/temporal-rs/actions/runs/53065009136)
at `88d9feb45` passed all four `probe=rollback`, `cancellation_stream=tiered-mapped`
jobs: pinned Go and Rust senders, each 2→4 and 4→2, pinned Go receiver,
stable Rust Matching. The current scenario no longer updates replication
task rows. The Rust-only checkpoint loss probes still fault shard metadata.

All four sources stored ordinary cancellation History 3145735 with priority
Unspecified, sent as HIGH. After Go applied the 13 events, the eval invoked
`GenerateLastHistoryReplicationTasks` on the still-running workflow targeting
`active`. Both sources generated LOW History 3145736 for [11,14) and LOW
SyncHSM 3145737. This matches Go `workflow/task_generator.go` and Rust
`engine/reset/repair.rs`. The gap was in Rust stream conversion, not priority
assignment: the companion HSM task previously fell through to unsupported
non-HistoryV2. The tiered LOW arm now checks target clusters and uses the
existing SyncHSM converter (including buffered-event guard) and raw task info.

With migration payloads withheld, each sender persisted overall/high/low
`[3145736,3145738,3145736]`. After sequential restart (range 3→4), the
relay saw each real LOW payload once on the resumed path and no duplicate
ordinary HIGH delivery. A further reconnect reached aggregate ACK 4194304;
final success required the durable minimum beyond SyncHSM and the same 13
passive events. Go controls used zero shard update intervals; Rust retained
normal timing. The LOW History intentionally repeats the latest batch, not
a second cancellation. This tests source migration, not receiver bootstrap.

## Graceful sender interchange between LOW History and SyncHSM

Focused Actions `53071128938` (`6b137cb10`, rollback, Rust Matching,
`cancellation_stream=tiered-swap`) passed Go→Rust and Rust→Go on both
2→4 and 4→2. Matching stayed up. Pinned Go registered and replicated a
loopback completion callback with `history.enableCHASMCallbacks=false`;
Rust does not support initial legacy callback registration. For Rust→Go,
Rust took over at the pending cancellation restart before generating the
migration. Wait for both directions' ACKs before registration: in run
`53068227190` the reverse reader was ready before the forward sender opened.
Zero shard update intervals are fixture-only. No remote bootstrap changes.

The relay delivered natural LOW History 3145736 and withheld SyncHSM
3145737 and its later LOW watermarks. HIGH advanced independently. After
SIGTERM and successful Wait, before launching the other binary, durable
overall/high/low remained `[3145737,3145738,3145737]`. Range 3→4 resumed
at SyncHSM, not History. All four reached `[4194304,4194304,4194304]` and
retained aggregate ACK 4194304 on another reconnect, one ordinary HIGH,
one LOW History replay, one forwarded SyncHSM and exactly 13 matching events.

Go rebuild assigns a local request ID (`53066975064`); compare decoded
`callbacks.Callback/1-1-0` across databases excluding only that ID. Wire
children must match the source including request ID with transition count
sanitized to 1 (`workflow.SanitizeStateMachineNode`). After reconnect the
passive database tree must match its own original bytes including local ID,
STANDBY state and zero attempts. This proves nonempty equal-state replay,
not application of a newer callback transition or callback dispatch.

## Replacement after SyncHSM processing, before sender ACK

Focused Actions `53072558544` (`f57e9954d`, rollback, Rust Matching,
`cancellation_stream=tiered-swap-unacked`) passed all four combinations of
Go→Rust and Rust→Go on 2→4 and 4→2. Unlike `tiered-swap`, the relay first
forwarded the LOW History ACK, then delivered SyncHSM 3145737 to pinned Go.
Go reported LOW 3145738, proving processing before shutdown. The relay
retained the previous LOW watermark and timestamp on upstream ACKs, capped
the aggregate at that boundary and left HIGH untouched. All four durable
overall/high/low positions after graceful stop were `[3145737,3145738,3145737]`.

The replacement replayed the same SyncHSM ID once with protobuf-equal
attributes. Neither HIGH cancellation nor LOW History was resent. Passive
SQL before replacement and after reconnect retained the original callback
tree including its local request ID and zero attempts. All 13 events matched;
range 3→4 converged to 4194304 on all scopes and another reconnect retained
that durable minimum. This is at-least-once delivery with idempotent equal-state
processing, not evidence of exactly-once transport or a new callback transition.

## HIGH ACK loss while LOW drains

Focused Actions `53075694724` (`ea753a6d2`, rollback, Rust Matching,
`cancellation_stream=tiered-swap-high`) passed Go→Rust and Rust→Go on
2→4 and 4→2. Pinned Go processed HIGH cancellation 3145735. The relay
retained the last real HIGH ACK and timestamp, capping the aggregate but
forwarding LOW normally. LOW History and SyncHSM drained before graceful
shutdown. Durable overall/high/low was `[2097152,2097152,3145738]` in all
four cases. The replacement replayed just HIGH, once, with protobuf-equal
History attributes. Neither LOW task repeated. After another reconnect the
aggregate ACK and durable minimum were 4194304. All 13 events and the
passive callback tree, including local request ID and zero attempts, matched
before replacement and after replay. No runtime change was needed.

Setup finding from `53074360830`: on 2→4, the sibling 1→3 ACK can change
the shard during the warm missing-reader fault, failing the exact restore
CAS before the replay experiment. This mode pauses same-source sibling
ACKs during that fault only and resumes them after successful restoration;
it does not weaken the CAS, required-reader rejection or sibling checks.

## Simultaneous HIGH and LOW ACK loss after processing

Focused Actions `53077681760` (`ddc0a0f0f`, rollback, Rust Matching,
`cancellation_stream=tiered-swap-both`) passed Go→Rust and Rust→Go on
both 2→4 and 4→2. The relay observed pinned Go's two processing watermarks
independently, withholding HIGH cancellation and LOW SyncHSM ACK progress
while allowing the intervening LOW History ACK through. After graceful
shutdown all four durable overall/high/low positions were
`[2097152,2097152,3145737]`.

Both replacement implementations sent LOW SyncHSM 3145737 first, then
HIGH cancellation 3145735. This is observed wire order, not a total-order
guarantee across lanes. Each replay matched its original attributes once;
acknowledged LOW History 3145736 never repeated. Passive history matched
all 13 events, and the callback tree retained its local request ID and zero
attempts before replacement and after reconnect. Aggregate ACK and durable
minimum converged to 4194304. No production changes were necessary.

## Selective ACK between two graceful replacements

Focused Actions `53079261307` (`7d855062f`, rollback, Rust Matching,
`cancellation_stream=tiered-swap-return`) passed all eight Go→Rust→Go and
Rust→Go→Rust combinations on 2→4 and 4→2 with either lane remaining.
Both first replays had to match their original attributes, in either order.
The relay retained one lane's prior ACK across the first replacement and
observed processing on that lane before stopping the intermediate sender.

With HIGH still pending, durable overall/high/low after the second stop was
`[2097152,2097152,4194304]`; only HIGH History 3145735 replayed on return.
With LOW still pending it was `[3145737,4194304,3145737]`; only LOW SyncHSM
3145737 replayed on return. LOW History 3145736 never repeated. The passive
callback tree including local request ID and zero attempts, and all 13 events,
matched before each replacement and after reconnect. All eight aggregate
ACKs and durable minima reached 5242880. No runtime divergence observed.

## Fresh HIGH work between selective ACK and return

Focused Actions `53082934917` (`c2eb35e50`, rollback, Rust Matching,
`cancellation_stream=tiered-swap-return-fresh`) passed eight cases: both
Go→Rust→Go and Rust→Go→Rust, 2→4 and 4→2, either lane pending. After the
intermediate checkpoint, the owner started a different workflow on shard 1
with a dedicated queue. Before stopping it, require the two start/schedule
events on both clusters and the unblocked lane past the fresh task.

When HIGH remained held, positions reached `[2097152,2097152,4194312]`.
The returning sender replayed the older cancellation and then the fresh
HIGH task: a cumulative HIGH ACK cannot skip the older task. With LOW held,
positions reached `[3145737,4194312,3145737]`; only SyncHSM replayed, and
the fresh HIGH task had one delivery total. No cross-lane order is required.
The fresh task ID varied (4194309 or 4194310), so compare actual IDs, not
offsets. After reconnect, both histories (13 and 2 events), callback identity,
fresh current run and cluster-local create request IDs remained unchanged.
All aggregate ACKs and durable minima reached 5242880. No runtime fix needed.

## Fresh LOW migration between selective ACK and return

Focused Actions `53084916033` (`786e96371`, rollback, Rust Matching,
`cancellation_stream=tiered-swap-return-low`) passed all eight combinations
of Go→Rust→Go and Rust→Go→Rust, 2→4 and 4→2 shards, HIGH or LOW held.
After the selective ACK the intermediate owner called the migration API
again on the running callback workflow. Fresh LOW History 4194304 and
SyncHSM 4194305 matched source rows and prior payloads. Pinned Go reported
LOW 4194306 before shutdown even when that ACK was withheld upstream.

With HIGH pending, durable overall/high/low reached `[2097152,2097152,4194306]`;
only HIGH cancellation replayed on return. With LOW pending the split was
`[3145737,4194306,3145737]`; the older unacknowledged SyncHSM replayed
before the fresh LOW History and SyncHSM, once each. The original acknowledged
LOW History never repeated. Only within-lane order is asserted. All 13 events
and the passive callback tree including local request ID and zero attempts
were unchanged, and aggregate ACK and durable minimum reached 5242880.
These are new task IDs for equal state, not a newer callback transition.

## Partial LOW ACK between fresh History and SyncHSM

Focused Actions `53086778662` (`68007bcc3`, rollback, Rust Matching,
`cancellation_stream=tiered-swap-partial`) passed all six pinned Go→Go→Go,
Go→Rust→Go and Rust→Go→Rust cases on 2→4 and 4→2. Fresh LOW History
4194304 and SyncHSM 4194305 were separate frames. The relay waited for
Go's actual LOW ACK 4194305 before sending SyncHSM, without splitting a
frame or inventing a task boundary. This cumulative ACK covers the older
SyncHSM as well. It then held the next LOW ACK (4194306) at the previously
observed position and timestamp while forwarding HIGH independently.

Durable overall/high/low moved from `[3145737,4194304,3145737]` to
`[4194305,4194306,4194305]` and survived graceful shutdown. Only fresh
SyncHSM replayed on return, once, with identical attributes. Fresh History
had one delivery total. All 13 passive events and the callback tree including
local request ID and zero attempts stayed unchanged. Aggregate ACK and
durable minimum converged to 5242880 after reconnect. This establishes
separate ACK granularity under paced delivery, not a guarantee that unpaced
traffic produces one ACK per task. No runtime changes were required.

## Graceful replacement before the partial LOW checkpoint flushes

Focused Actions run 53088606951 (`a20de4a8b`, rollback, Rust Matching,
`tiered-swap-partial-buffered`) passed Go→Go→Go, Go→Rust→Go and Rust→Go→Rust
on both 2→4 and 4→2 with a pinned Go receiver. Only the intermediate History
sender used a 20s shard update minimum. The relay waited for a successful
send of the genuine LOW 4194305 before releasing SyncHSM, not for a SQL
flush. The receiver processed through 4194306; HIGH advanced independently
to 4194306 on the wire while LOW stayed at 4194305.

In all six cases SQL overall/HIGH/LOW was `[3145737,4194304,3145737]` both
before SIGTERM and after process exit, before starting the next owner.
Graceful shutdown therefore does **not** guarantee a final ACK flush. Use
the post-exit inclusive LOW position, not the transmitted ACK, to predict
replay. Original SyncHSM 3145737, fresh History 4194304 and fresh SyncHSM
4194305 each replayed once. No original HIGH History replayed on return.
These duplicates were permitted, not lost work: fresh History had two
deliveries total, passive history stayed at 13 events, callback state and
local request ID were unchanged, and ACK and durable minimum reached
5242880 after reconnect. No Go/Rust divergence or runtime fix was observed.

## Distinguishing a sent ACK from a processed ACK

`tiered-swap-partial-processed` (Actions 53091361486, `2edf7faf3`) passed
the same six sender/layout cases. A successful relay send alone is not a
processing barrier. Before generating the fresh pair, the relay gates the
target reader: HIGH above 4194304 may pass only in a frame carrying LOW
4194305 (fresh History + 1, checked against the actual SyncHSM ID). It
does not advance either watermark. Other mapped readers remain independent.

Pinned Go `replication/stream_sender.go` and Rust `handler/replication.rs`
both update the queue reader before publishing HIGH minus one to remote
reader info. The sender's live `GetReplicationStatus` reports the minimum
across mapped readers. Thus seeing `AckedTaskId + 1` advance from 4194304
to 4194306 proves the gated reader processed that partial LOW, even with
a sibling. This is an ordering witness, not a direct LOW field in the RPC.

After that observation, all six SQL reads still showed overall/HIGH/LOW
`[3145737,4194304,3145737]`, unchanged after graceful exit. Original LOW
SyncHSM and both fresh LOW tasks replayed; original HIGH did not replay
again. Passive history and callback checks passed and the durable minimum
and ACK reached 5242880 on reconnect. Processing did not imply durability
with the fixture's 20s throttle. No server instrumentation was needed.

## Planned sender cutover after natural persistence

Actions 53093732140 (`f9512e381`, `tiered-swap-partial-planned`) passed
Go→Go→Go, Go→Rust→Go and Rust→Go→Rust on 2→4 and 4→2. It reuses the
processing barrier and 20s intermediate throttle of immediate control
53091361486, but delays SIGTERM until the following read-only checks pass:

1. Keep the owner and normal ACK traffic running. For the selected source
   shard and mapped reader, read the persisted shard range ID and three
   canonical queue scopes together. Require unchanged ownership, monotonic
   lanes, overall = min(HIGH, LOW), LOW at the held inclusive boundary and
   HIGH beyond it. Live status alone cannot prove this. No forced writes.
2. Poll 500ms apart with a deadline. The 1s negative control blocked all
   six at `[3145737,4194304,3145737]`. A separate 45s budget with the same
   owner observed `[4194305,4194306,4194305]` after 16.9–18.0s. On a stall,
   abort the planned replacement; never treat elapsed time as readiness.
   A read error, malformed state, regression or epoch change also fails closed.
3. Check passive history and callback state, stop and reap the sender, then
   re-read SQL before launching its replacement. All six checkpoints held.
   Only fresh SyncHSM replayed, versus three LOW tasks on immediate exit.
   Fresh History arrived once total. Passive history stayed at 13 events,
   the callback tree and local request ID were unchanged, and ACK and
   durable minimum converged to 5242880 after reconnect.

The short budget exercises delayed persistence, not a database outage.
These timings are not a flush guarantee. The exact LOW equality relies on
this fixture's deliberate hold; the selected reader is not evidence that
all other readers are ready, nor does this check fence concurrent owners.
