# Replication progress after an early RawHistoryV2 terminal page

Starting at b7093564e, the raw reader could end successfully when a suffix
was missing. The stream consumer still owes the complete exclusive gap.
Pinned Go 6f1263af4e13f70502187053004d4680d582e043 fetches the raw pages in
`service/history/replication/eventhandler/remote_history_paginated_fetcher.go`.
`ExecutableHistoryTask.HandleErr` retries Execute after successful resend.
The outstanding gap can therefore trigger another resend. Rust checks the
next expected event against the exclusive end in `apply_stream_history`
before retrying the task. The server stream propagates apply errors before
advertising the batch watermark. No runtime change was indicated.

`history-raw-terminal.yml` calls the isolated `raw-terminal` pair. A Go
source emits workflow events 1–5 and a retry successor. The forward relay
omits event 3 from delivery and records the task starting at 4 on shard 1.
For the first (2,4) fetch it verifies the real event then empties batches,
node IDs and continuation, retaining the version history. Before releasing
the retry, query standby History directly and require next event 3 and a
version tip of 2. Watch inclusive and high-priority watermarks across stream
reconnects. Any observed advance past the blocked task before release fails
the check. Require a later covering acknowledgement and the existing full
predecessor and successor comparison, including duplicate delivery.

[Actions 53049230318](https://github.com/auenkr/temporal-rs/actions/runs/53049230318)
passed at ff447fe6b. Both receivers made two fetches. Go blocked at 1048620
and recovered to 1048629. Rust blocked at 1048596 and recovered to 1048606.
The earlier workflow startup failed before jobs ran because the reusable
workflow needed actions read permission. The push trigger was removed.

This simulates one missing suffix at the RPC boundary. It checks observed
wire acknowledgements and standby state before release, not a durable
checkpoint during a crash, permanent loss or DLQ exhaustion. The separate
physical deletion eval covers storage. Branch identity checks are unchanged.

## Durable reader across two standby crashes

[Focused Actions 53050358031](https://github.com/auenkr/temporal-rs/actions/runs/53050358031)
passed at `0b79a7067` from `779ed5ce1`. The manual workflow defaults to the
restart fixture. Clear the restart option for the original uninterrupted pair.

Hold the retry RPC on each owner after confirming next event 3 and version
tip 2. Read the Go source's PostgreSQL shard 1 replication queue reader
`2<<32|1` via `pollCheckpoint`. Require a positive nondecreasing inclusive
minimum no higher than the blocked task. Kill only the isolated standby
History process, verify executable and PID replacement, and require the
old RPC to cancel. Only the third owner receives event 3. The source and
relay stay up, so acknowledgement observation covers reconnects.

- Go → Go → Go kept 1048593 across all three samples for task 1048647.
  The recovered wire acknowledgement and persisted reader reached 1048656.
- Rust → Go → Rust kept 1048576 across all three samples for task 1048597.
  The recovered wire acknowledgement and persisted reader reached 1048606.

Both lanes made four fetches including the initial empty response. No
observed acknowledgement covered the blocked task before release. Both
verified predecessor and successor histories, mutable state and duplicate
replay. This samples the durable source reader at each receiver boundary
and after recovery. It does not restart the source or simulate permanent
loss. The fixture shortens shard write intervals on disposable Actions
PostgreSQL. No service or branch-validation change was needed.

## Sequential source and receiver crashes with event 3 withheld

[Focused Actions 53051296085](https://github.com/auenkr/temporal-rs/actions/runs/53051296085)
passed at `a1f851906` from `2074b49bd`. Enable `restart` and `source_restart`
in the manual workflow for this pair. The fixture holds each receiver's
retry after checking next event 3 and version tip 2. Kill source History,
read the durable reader offline, then start only its replacement. Require
the replacement to return the same complete event 3 page through active
Frontend and acquire a higher shard range ID before killing the receiver.
The cached retry is discarded. Each replacement receiver must fetch again.
The source and receiver are never intentionally down together.

- Pinned Go on both sides kept the inclusive reader at 1048597, equal to
  the blocked task ID and therefore still eligible for replay.
- Go → Rust → Go source with Rust → Go → Rust receiver kept the reader at
  1048612 for blocked task 1048620. Both offline samples and both reopened
  samples matched the original reader in each lane.
- Both source ranges advanced 1 → 2 → 3. Neither lane reported a covering
  wire acknowledgement before release. After four fetches and release,
  both persisted and wire positions reached 3145728. This is a queue
  position, not an event count. Both lanes checked predecessor and successor
  histories and mutable state again after each of two duplicate deliveries.

No Rust correction was indicated. These are boundary samples of the
source reader with a live relay and isolated PostgreSQL databases. They
do not establish behavior under simultaneous process loss or permanent gaps.

## Joint History downtime with the resend gated

[Focused Actions 53052111496](https://github.com/auenkr/temporal-rs/actions/runs/53052111496)
passed at `5df050be7` from `b84ac4c66`. Select `joint_downtime` in the
manual workflow. Each lane runs two outages. Verify the receiver executable,
kill it and wait for SIGKILL exit and RPC cancellation. Then verify, kill
and reap source History. Read the source reader while both are down. Start
source History in the vacant slot, require a higher range ID and the same
raw page through Frontend, then start standby History in its vacant slot.
The logs show both exits before either launch on all four outages.

- Pinned Go kept the inclusive reader at blocked task 1048620 through both
  outages and the final pre-release sample.
- Go → Rust → Go source and Rust → Go → Rust receiver recorded 1048576
  offline and reopened on each outage. The final receiver sampled 1048583,
  still below blocked task 1048597. Earlier tasks can advance safely.
- Source range IDs progressed 1 → 2 → 3. All six receiver samples showed
  next event 3 and version tip 2. Neither wire acknowledgements nor the
  sampled checkpoints passed the gap before release. Both lanes made four
  fetches, recovered wire and durable positions to 3145728, and verified
  linked histories and mutable state after two duplicate deliveries.

No Rust correction was indicated. Only History processes were down together.
The relay, Frontends and disposable PostgreSQL databases remained available.

## Fresh forward relay during joint downtime

[Focused Actions 53053187034](https://github.com/auenkr/temporal-rs/actions/runs/53053187034)
passed at `559ab75ce` from `16cda5128`. Select `relay_restart` for this
isolated two-lane fixture. The eval starts the forward relay as a separate
process. On each outage it reaps standby History, waits for RPC cancellation,
reaps active History, then kills and reaps the relay and drains observations.
It reads the durable checkpoint with all three down. A new relay binds the
same loopback address before source and standby start in that order.

Each relay opens its own upstream connection, identifies the event 4 task
from the live stream, drops streamed event 3 and returns an empty terminal
page on its first (2,4) fetch. Its retry waits for a release byte on stdin.
Only the last relay gets that byte. The controller collects observations
on a separate pipe, including early acknowledgements and the expected raw
page for comparison against a direct source read. It supplies no saved
page, task ID, queue position or stream state to any replacement. Reusing
the address is necessary because the cluster registration survives.

- Go relay PIDs 6331, 6616 and 6743 rediscovered task 1048594. The inclusive
  reader stayed at 1048594. Recovered wire and durable positions were 3145728.
- Mixed relay PIDs 6692, 6952 and 7084 rediscovered task 1048647. The Go →
  Rust → Go source recorded offline and reopened checkpoints of 1048576
  then 1048647. The Rust → Go → Rust receiver recovered with wire position
  3145748 and persisted position 3145728. Both covered the task after release.
- Each lane made six fetches. Every receiver expected event 3 with version
  tip 2 before release. No observed acknowledgement passed the gap early.
  Both checked linked histories and mutable state after two duplicate replays.

The controller, reverse relay, Frontends, supporting services and disposable
PostgreSQL databases stay live. This exercises loss of all forward relay and
History process memory, not a full infrastructure outage. No Rust change
was indicated.

## Both relays replaced and reverse readiness measured independently

[Focused Actions 53054109850](https://github.com/auenkr/temporal-rs/actions/runs/53054109850)
passed at `775adbf3e` from `52aa6ae83`. Select `both_relays` on the manual
workflow. Each lane killed and reaped both History processes and both relay
processes twice before launching replacements. Both relays bind their
original addresses with new upstream connections. The controller clears
reverse task and acknowledgement observations before each new process.
The relays receive direction, address and a release byte, never prior task
IDs, pages or watermarks. The controller and Frontends remain live.

Forward recovery does not prove reverse readiness. In this retry and
termination scenario, with no cancellation test, the first forward retry
arrived before any reverse acknowledgement on both replacement Go control
relays and the last mixed relay. Each subsequently sent a positive shard 1
acknowledgement. At failback both lanes still lagged the reverse termination.
Require the observed reverse task, a successfully forwarded acknowledgement
past it, a covering persisted standby reader and exact three-event history.
A one-shot check at failback can race normal delivery even on pinned Go.

- Go reverse PIDs 6844, 7157 and 7294. At failback 3145728 was below task
  3145791. Wire and persisted positions later reached 3145792.
- Mixed reverse PIDs 6721, 6995 and 7121. At failback 3145759 was below
  task 3145764. Wire and persisted positions later reached 3145773.
- Both lanes rediscovered forward task 1048620 in all three generations.
  Go stayed at 1048620. Mixed offline positions were 1048596 and the final
  gated sample was 1048606. No forward acknowledgement covered the task
  early. Each lane made six fetches, checked next event 3 and version tip 2
  on every receiver, and verified linked histories and mutable state after
  two duplicate deliveries. Recovered forward wire/persisted positions were
  3145748/3145728 on Go and 3145740/3145739 on mixed.

The timing difference calls for an explicit fixture wait. No Rust service
change was indicated. The temporary branch push trigger was removed.

## Opt-in read-only reverse failback readiness

[Focused Actions 53055080933](https://github.com/auenkr/temporal-rs/actions/runs/53055080933)
passed at `a3d7c1be1` from `f5aafe549`. Select `failback_readiness` for the
two-relay fixture with the extra readiness controls. `both_relays` alone
retains the original immediate observation and subsequent comparison.

Identify the reverse termination by successor run and source task ID on
shard 1. Require a positive task ID, an acknowledgement from the current
stream strictly past it, and a persisted reverse reader strictly past it.
Read `global_standby.shards` with SELECT for queue 3, reader `1<<32|1`.
A new stream gets a distinct observation object even if its relay reuses
stream number 1. Discard late reports from older streams. Check identity
again after the database read. This is an instantaneous observation and
does not reserve ownership. Only the fixture controls delivery and relay
lifetimes. The check never writes state or advances a watermark.

The immediate failback samples still lagged. The fixture held delivery
until it observed the target, rejected the original pre-outage stream,
and waited on explicit coverage with the existing bounded condition helper.
After coverage, stop and reap the reverse relay. The old acknowledgement
and reader still cover the target numerically but readiness must be false.
Reconnect with no injected cursor or task, require fresh coverage of the
original target, and reject the old stream again.

- Go target 3145745. Held ack and reader 3145728. Pre-outage ack 1048586.
  Live coverage 3145746 was rejected after disconnect and accepted from
  the new stream at the same position.
- Mixed target 3145760. Held ack and reader 3145756. Pre-outage ack 1048580.
  The same live, stale and reconnected checks passed at 3145762.

Both lanes verified reverse history equality, forward gap safety, linked
histories and mutable state after two duplicate deliveries. This check is
specific to the isolated single-scope reader and does not alter runtime
failback behavior. No cancellation suite or arbitrary delay was required.

## Four-shard failback with one lagging reader

[Actions 53056047772](https://github.com/auenkr/temporal-rs/actions/runs/53056047772)
passed at `fc7583427` from `1b60a19f9`. Select `multi_shard_readiness` in
the focused workflow. Both lanes repeat the sequential History and relay
handoffs. The fixture holds shard 1's termination and starts independent
workflows on shards 2–4 while standby owns the namespace. Match each task
to its run and compare the two-event histories on both clusters with
redirection disabled before releasing the held termination.

The observer reads all four shard rows in one ordered PostgreSQL SELECT.
For shard S it requires a live matching stream, acknowledgement and queue
3 reader `(1<<32)|S` both strictly past that shard's task. Check stream
identity again after the read. The four results are combined with AND.
The targets survive in the observer only, never in a replacement relay.
This assumes four equally mapped shards with one scope per reader.

- Go targets in shard order were 3145769, 3145733, 3145754, 3145780.
  Held wire and persisted positions were 3145728, 3145736, 3145756,
  3145782. Even though shard 4 exceeded shard 1's numeric target the
  overall result was false. Shard 1 reached 3145770 after release.
- Mixed targets were 3145778, 3145769, 3145733, 3145733. Held positions
  were 3145774, 3145772, 3145736, 3145736. The result was false with
  three healthy shards. Shard 1 reached 3145790 after release.

Both lanes returned true only with all four covered, rejected the stale
covering acknowledgement and verified all four original targets again on
fresh streams after reconnect. The existing forward gap, linked history,
mutable state, duplicate and reverse history assertions passed. Only the
fixture creates workflows. The readiness check is read-only.

## Unequal reverse readers

[Focused run 53057115406](https://github.com/auenkr/temporal-rs/actions/runs/53057115406)
at `a22a7bc3d` passed all four jobs. Select `unequal_readiness` in History
early terminal resend to reproduce one direction with both Go and mixed
owners. Counts run from standby to active after promotion. Each sequential
owner had to acknowledge all four live pairs. The relay compares the actual
server and client shard headers with pinned Go `common.MapShardID` in both
directions. The Rust receiver opened the same pairs as Go and the Rust
sender delivered the three healthy histories while holding 1→1.

- `2to4` mapped 1→1, 2→2, 1→3, 2→4. Mixed 1→3 reached 3145788 while
  1→1 remained at 3145774 against target 3145778. Sharing a source did
  not allow the faster reader to satisfy the held reader. After release
  1→1 reached 3145788. Go moved from 3145784 to 3145798 for 3145789.
- `4to2` mapped 1→1, 2→2, 3→1, 4→2. Sharing destination 1 still requires
  separate source rows. Mixed 1→1 moved from 3145759 to 3145766 for
  3145764. Go moved from 3145830 to 3145836 for 3145835.

Each sample reads one PostgreSQL snapshot of the reverse source rows,
queue 3, reader `(1 << 32) | destinationShard` for active cluster ID 1.
Exactly one scope is required. Missing readers and multiple scopes fail
closed. Tiered and split predicate scopes are outside this proof. For each
pair the eval separately zeroes its persisted position and marks its stream
stale on copies of a covering observation. Both controls reject readiness
without touching storage. Stopping the relay also invalidated the real
covering 1→1 stream. A fresh relay covered all original targets in every job.

Counts must be positive and one must divide the other. For example 3→4
is unsupported and must be excluded before calling the mapping helpers.
The four-slot fixture covers 4→4, 2→4 and 4→2 only. The larger shard ID
indexes each pair and determines the workflow hash bucket. The check is
read-only and scoped to the observed tasks, with no global cutover guarantee.

## Tiered reverse readiness with sequential owners

[Focused run 53058063354](https://github.com/auenkr/temporal-rs/actions/runs/53058063354)
at `48058e587` passed the Go baseline and mixed lane. Select `tiered_readiness`
in History early terminal resend. This mode uses four equally mapped shards
and enables `history.EnableReplicationTaskTieredProcessing` in both clusters.
It supersedes the single-scope restriction above only in this mode.

Pinned Go `service/history/replication/stream_sender.go` stores overall,
high and low in slots 0, 1 and 2. `priorityScopeIndex` in
`replication_reader_group.go` uses those slots for restart. For failback
we require both priorities. The reverse wire acknowledgement must contain
both positions and their minimum as overall. `durableNext` checks the same
minimum through `tieredPositions`, universal immediate ranges ending at
MaxInt64 and no predicate groups. Require exactly three scopes in this mode
even though Go can resume from a single legacy cursor. Unknown extra scopes,
predicate partitions and reader-group extensions need separate semantics.
The observer only reads persisted state. It never edits acknowledgements.

**Live evidence.** Go replaced Go twice. The mixed forward receiver ran
Rust → Go → Rust while the source ran Go → Rust → Go. All four reverse
streams had fresh acknowledgements at each owner. With the termination
held and the other three readers covered, all three positions on reader
1 were 3145728 for Go (target 3145745) and 3145740 for mixed (target
3145744). Both reached 3145746 after release. Stopping the relay rejected
those covering values as stale. New relays covered the same targets again.

**Synthetic evidence.** The captured live triples above had equal priority
positions. On a private clone of the covering reader before and after
reconnect, lower each priority in turn to the target while keeping the
other priority and live wire acknowledgement advanced. An unchanged overall
is inconsistent and rejected. Correcting overall to the target yields a
valid but behind reader. Advancing both lagging positions by one restores
readiness. Empty, truncated, nil-entry and extra-scope controls also fail
closed. This does not establish live priority skew or tiered unequal-shard
coverage. No shared polling implementation or production service changed.

## Live priority lag on unequal tiered readers

[Focused run 53058843533](https://github.com/auenkr/temporal-rs/actions/runs/53058843533)
at `271733f53` passed all four jobs with pinned Go and sequential mixed
owners. Enable `tiered_readiness` and select `unequal_readiness` as `2to4`
or `4to2` in History early terminal resend. Equal counts retain the prior
whole-stream hold.

The isolated reverse relay buffers the high-priority termination on 1→1
and any following high frames in order. It forwards unmodified low frames
until their exclusive watermark passes the target, then waits for release.
A low frame already delivered before the termination can also cover it.
The receiver generates its own acknowledgements. The observer requires
high ≤ target < low both on the current stream and in the SQL checkpoint,
with overall equal to the minimum. Each other mapped pair must independently
cover its own task. Sharing a source (1→3) or destination (3→1) cannot
compensate for the held reader.

Observed live high and low positions agreed on wire and disk. Readiness was
false in every held sample. The last column gives the overall position after
release and again with a fresh relay over the original targets.

| Reverse counts | Owners | Target | Held high | Advanced low | Recovered |
| --- | --- | ---: | ---: | ---: | ---: |
| 2→4 | Go | 3145815 | 3145728 | 3145816 | 3145824 |
| 2→4 | Mixed | 3145814 | 3145809 | 3145815 | 3145834 |
| 4→2 | Go | 3145816 | 3145811 | 3145817 | 3145817 |
| 4→2 | Mixed | 3145814 | 3145809 | 3145815 | 3145816 |

All four jobs rejected the stopped relay's covering acknowledgement before
reconnect. The live split proves high-priority lag while low progresses.
Low-only lag and malformed scope layouts remain synthetic controls on
cloned observations. No acknowledgements or persisted values were forged.

## Live LOW snapshot lag with later HIGH history

[Focused run 53059832702](https://github.com/auenkr/temporal-rs/actions/runs/53059832702)
at `f86b45ef2` passed both unequal mappings for pinned Go and mixed
sequential owners. Choose `low-2to4` or `low-4to2` under `unequal_readiness`
to enable this tiered mode. These live observations supersede the previous
limitation on LOW-only lag.

First replicate the retry successor's termination and compare its exact
history. On the promoted standby, call `GenerateLastHistoryReplicationTasks`
for that closed run targeting active. The 1→1 relay holds the actual forced
LOW `SyncWorkflowState` frame and subsequent LOW frames in order. Check
priority, run, source task ID, force flags and destination. After observing
the held task, start another workflow hashing to the same pair. Require a
later HIGH history task and exact destination history before release.
The other three mapped readers also have to cover their independent tasks.

| Mapping | Owners | LOW task and held LOW position | Later HIGH task | Held HIGH position | Recovered minimum |
| --- | --- | ---: | ---: | ---: | ---: |
| 2→4 | Go | 3145766 | 3145770 | 3145771 | 3145783 |
| 2→4 | Mixed | 3145803 | 3145809 | 3145810 | 3145820 |
| 4→2 | Go | 3145746 | 3145751 | 3145752 | 3145765 |
| 4→2 | Mixed | 3145746 | 3145752 | 3145753 | 3145755 |

Wire and persisted positions agreed during the hold. Equality with the LOW
task still means pending. Every lane remained unready until release and
durable coverage, rejected stale coverage after relay shutdown and recovered
on fresh streams at the same minimum. This is a closed snapshot for an
already replicated run, so it exercises delivery and checkpointing without
proving missing-run bootstrap. The final mixed reverse sender was Rust and
the receiver Go. Malformed reader controls still use private copies.

## Missing closed root delivered after failback

Use `low-bootstrap-2to4` or `low-bootstrap-4to2` for Go → Go and Rust → Go.
The `low-bootstrap-rust-2to4` and `low-bootstrap-rust-4to2` choices run only
Go → Rust. Directions describe the final reverse snapshot. In the latter
jobs replace both History owners sequentially after the ancestry checks
and promotion. Moving that swap earlier ran a Rust-only ancestry assertion
against Go in [53061758649](https://github.com/auenkr/temporal-rs/actions/runs/53061758649).

The isolated relay removes just the two HIGH history payloads for a new
terminated root while preserving frame watermarks. It holds the actual
forced LOW snapshot, passes a later HIGH workflow on the same pair and
requires the other three readers to cover their tasks. Immediately before
release after failback, PostgreSQL must show no execution or current row for
the run. Readiness is false with LOW at or below its task. After durable
coverage, require one execution on shard 1 with next event 4, one current
row, exact source history, completed/terminated mutable state, matching run
and a single version tip at event 3. Replay the captured snapshot twice via
ReplicateWorkflowState and repeat all checks. The first delivery uses the
real stream. The duplicate deliveries are direct RPCs. Every lane rejected
a stopped covering stream and covered the same targets after reconnect.

[53060990350](https://github.com/auenkr/temporal-rs/actions/runs/53060990350)
at `8e0a18e41` passed all four Go receiver jobs. Both Rust receiver jobs in
[53062429403](https://github.com/auenkr/temporal-rs/actions/runs/53062429403)
rejected the previous owner after promotion with `unsupported snapshot
namespace ownership`. The namespace had advanced while LOW was held.
[53063471057](https://github.com/auenkr/temporal-rs/actions/runs/53063471057)
at `0fbe19d42` passed both Rust receiver jobs after the fix.

| Mapping | Sender → receiver | LOW task | Held LOW | Recovered minimum | Reconnected |
| --- | --- | ---: | ---: | ---: | ---: |
| 2→4 | Go → Go | 3145826 | 3145826 | 3145843 | 3145843 |
| 4→2 | Go → Go | 3145826 | 3145826 | 3145835 | 3145845 |
| 2→4 | Rust → Go | 3145810 | 3145809 | 3145837 | 3145837 |
| 4→2 | Rust → Go | 3145760 | 3145759 | 3145769 | 3145769 |
| 2→4 | Go → Rust | 4194324 | 4194324 | 4194340 | 4194351 |
| 4→2 | Go → Rust | 4194324 | 4194324 | 4194333 | 4194333 |

Rust accepts the previous version only when the last two recorded failover
entries identify that transition, the local cluster is now active and the
source owns the snapshot version. The delayed missing-run path requires a
forced, unlinked three-event terminated root with no current owner. Normal
membership, branch, source and history validation and passive BrandNew
creation still apply. Older epochs, conflicting current owners and other
close shapes are outside this delayed bootstrap proof.

## Delayed completed root and reuse of its workflow ID

[Focused run 53065424703](https://github.com/auenkr/temporal-rs/actions/runs/53065424703)
at `0e2f1a105` passed all eight cases. In History early terminal resend select
`low-bootstrap-completed-2to4` for Go → Go and Rust → Go,
`low-bootstrap-rust-completed-2to4` for Go → Rust or
`low-bootstrap-rust-pair-completed-2to4` for Rust → Rust. Substitute `4to2`
for contraction. Directions refer to History at reverse delivery. The pair
keeps the Rust sender when replacing the Go receiver after promotion.

The worker polls a real workflow task and completes it with the run ID as
binary/plain result data. The five events include schedule, start, task
completion and workflow completion with links to events 2, 3 and 4.
[First attempt 53064512544](https://github.com/auenkr/temporal-rs/actions/runs/53064512544)
used the termination fixture's two-task assertion. Workflow task start
adds a third HIGH task. Require all three ordered IDs before LOW and remove
only those payloads. The live HIGH marker still replicates on the same pair.
The absent receiver stays unready until the forced LOW snapshot is released
and all four mapped readers cover their targets with fresh streams.

| Mapping | Sender → receiver | LOW target | Durable minimum | Reconnected |
| --- | --- | ---: | ---: | ---: |
| 2→4 | Go → Go | 3145832 | 3145849 | 3145849 |
| 2→4 | Rust → Go | 3145800 | 3145817 | 3145817 |
| 2→4 | Go → Rust | 4194330 | 4194347 | 4194347 |
| 2→4 | Rust → Rust | 3145816 | 3145817 | 3145833 |
| 4→2 | Go → Go | 3145766 | 3145775 | 3145789 |
| 4→2 | Rust → Go | 3145786 | 3145795 | 3145795 |
| 4→2 | Go → Rust | 4194330 | 4194339 | 4194339 |
| 4→2 | Rust → Rust | 3145803 | 3145812 | 3145812 |

Compare full protobuf history including result metadata and bytes, terminal
state and status, run ID, next event 6 and the event 5 version tip. Replay
the captured state directly while the restored run is current, then start
a newer run with the same workflow ID and replay again. PostgreSQL xmin and
ctid for both executions, current pointer and restored history tree/nodes
must remain unchanged across each replay. The newer two-event history must
remain current and the old result must still be readable by run ID.

Only the delayed close shape changed in Rust. A completed five-event root
uses the existing task-history validation and the same forced delivery,
previous owner, namespace membership, no-current-owner and passive creation
guards as the terminated root. Longer histories and linked runs remain
outside this exception. No shared reader checkpoint code changed.

## Delayed completed activity history and binary results

[Focused run 53067140253](https://github.com/auenkr/temporal-rs/actions/runs/53067140253)
at `6047d8c18` passed all eight combinations. Under `unequal_readiness`,
select `low-bootstrap-completed-activity-2to4` for Go → Go and Rust → Go,
`low-bootstrap-rust-completed-activity-2to4` for Go → Rust or
`low-bootstrap-rust-pair-completed-activity-2to4` for Rust → Rust. Replace
`2to4` with `4to2` for contraction.

A real worker schedules an activity, polls it, responds with a binary result,
then completes the next workflow task with a distinct binary result. Each
payload carries binary/plain metadata, NUL, non-UTF-8 bytes and the run ID.
All jobs observed schedule 5, activity start 6, result 7 and workflow close
11. The relay checks contiguous withheld HIGH events through the LOW tip
without assuming a batch count. It also suppresses activity sync for this
fixture workflow. The receiver is absent before release even while the
independent HIGH marker and three sibling readers have progressed.

Rust validates workflow-task completion → activity schedule → activity
start → activity completion → new workflow-task schedule using the recorded
IDs. The activity start may share its completion batch. Require the number
of closed activities to match the snapshot counter. Existing version,
source, ownership, branch, and unlinked root checks still apply. Live
coverage uses one successful first-attempt activity, with no pending work,
retry, parallel activity, child, timer or continuation.

| Mapping | Sender → receiver | LOW target | Durable minimum | Reconnected |
| --- | --- | ---: | ---: | ---: |
| 2→4 | Go → Go | 3145877 | 3145894 | 3145894 |
| 2→4 | Rust → Go | 3145857 | 3145874 | 3145874 |
| 2→4 | Go → Rust | 4194351 | 4194368 | 4194368 |
| 2→4 | Rust → Rust | 3145837 | 3145854 | 3145854 |
| 4→2 | Go → Go | 3145853 | 3145862 | 3145866 |
| 4→2 | Rust → Go | 3145787 | 3145796 | 3145796 |
| 4→2 | Go → Rust | 4194351 | 4194360 | 4194364 |
| 4→2 | Rust → Rust | 3145787 | 3145796 | 3145796 |

Every receiver returned exact source history, Completed status, next event
12 and the original version tip. There were no pending activity rows.
Two direct duplicate deliveries left persisted rows unchanged, including
after reuse of the workflow ID by a newer current run. Stale coverage was
rejected and all four mapped readers covered their targets on reconnect.

## Delayed LOW bootstrap after a retryable activity failure

[Focused Actions run 53068192464](https://github.com/auenkr/temporal-rs/actions/runs/53068192464)
passed all eight isolated cases at `447808271` against Go `6f1263af4`.
Use the `low-bootstrap-{completed,rust-completed,rust-pair-completed}-activity-retry-{2to4,4to2}`
manual choices. The first mode exercises both senders with a Go receiver.
The other two exercise Go and Rust senders respectively with a Rust receiver.
The first-attempt fixture remains the default for activity runs.

The worker failed attempt one with a retryable `TransientBootstrap` application
failure. A second poll returned the same activity and binary input with a new
token and attempt two. Both implementations folded the first failure into
`ActivityTaskStarted.last_failure` at event 6, preserving message, source,
type and binary details. There was no standalone activity failure event.
Rust accepts this second start only with a matching schedule, a policy allowing
another attempt and a retryable application failure. Ownership and linkage
checks remain in force. Later attempts and timeout failures remain outside
this bootstrap case.

| Sender → receiver | 2→4 target / first ready LOW | 4→2 target / first ready LOW |
| --- | --- | --- |
| Go → Go | 3145794 / 3145811 | 3145818 / 3145827 |
| Rust → Go | 3145828 / 3145845 | 3145814 / 3145827 |
| Go → Rust | 4194358 / 4194374 | 4194358 / 4194367 |
| Rust → Rust | 3145830 / 3145857 | 3145828 / 3145837 |

Every case recorded `bootstrap-retry-worker` on attempt two. Schedule 5,
start 6, activity result 7 and workflow result 11 survived exact history
comparison, including binary payloads. Receivers returned Completed, next ID
12 and no pending activities. Replaying the snapshot before and after workflow
ID reuse preserved the old history, newer current run and persisted row
versions. All eight regained readiness after reconnect.

## Delayed LOW bootstrap with parallel activities

[Isolated Actions run 53069240362](https://github.com/auenkr/temporal-rs/actions/runs/53069240362)
passed all eight cases at `8d3c448ea` against Go `6f1263af4`. Select
`low-bootstrap-{completed,rust-completed,rust-pair-completed}-activity-parallel-{2to4,4to2}`
for the same sender and receiver combinations as the retry matrix.

One workflow task issued two schedules. The worker polled both before
returning distinct binary results in reverse schedule order. In every run,
schedule 6 started at 7 and completed at 8. That result scheduled workflow
task 9. Schedule 5 started at 10 and completed at 11 while task 9 was still
pending. Task 9 started at 12 and completed at 13, closing the workflow at
14. Preserve the pending task's ID across the intervening result. Deriving
it from the event immediately before the workflow task start gives 11.

| Sender → receiver | 2→4 target / reconnect LOW | 4→2 target / reconnect LOW |
| --- | --- | --- |
| Go → Go | 3145820 / 3145837 | 3145862 / 3145875 |
| Rust → Go | 3145866 / 3145893 | 3145830 / 3145849 |
| Go → Rust | 4194360 / 4194391 | 4194360 / 4194373 |
| Rust → Rust | 3145797 / 3145814 | 3145796 / 3145805 |

Every receiver matched the exact 14-event history and binary payloads,
reported Completed and next ID 15, and had no pending activities. Both
snapshot replays preserved persisted rows and the second preserved the newer
current run. Every reconnect reached readiness. The new Rust path covers
two distinct schedules with first-attempt starts persisted alongside results
before the next workflow task starts. Larger groups, retries within the pair
and other interleavings remain unverified. Ownership and linkage gates are
unchanged.

## Parallel results separated by a workflow task

[Focused run 53071408164](https://github.com/auenkr/temporal-rs/actions/runs/53071408164)
passed all eight isolated cases at `498a72f4c` against Go `6f1263af4`.
Select `low-bootstrap-{completed,rust-completed,rust-pair-completed}-activity-parallel-interleaved-{2to4,4to2}`.
The first run stopped at fixture formatting. The runner now prints the Go
formatting diff for both bootstrap files before enforcing the existing check.

All three activities were picked up before returning any result. Schedule 7
started at 8 and completed at 9. A command-free workflow task completed at
12. DescribeWorkflowExecution then reported exactly `first` and `second`
started on attempt one. Schedule 6 started at 13 and completed at 14,
scheduling workflow task 15. Schedule 5 started at 16 and completed at 17.
Task 15 started at 18 and completed at 19. Event 20 closed the run.

Track outstanding schedule IDs independently of the pending workflow task.
Remove each schedule once and retain the task ID until it starts. A task
that finishes without commands while activities remain clears the pending
task so the next result schedules another. Reject duplicate activity names,
unmatched results, inconsistent task links and outstanding work at close.
The validator accepts variable group sizes for these batch shapes. The new
matrix exercises three first-attempt activities with starts persisted beside
results. Buffered results during a running task and parallel retries remain
outside this evidence. Ownership and replication linkage checks are unchanged.

| Sender → receiver | 2→4 target / reconnect LOW | 4→2 target / reconnect LOW |
| --- | --- | --- |
| Go → Go | 3145836 / 3145867 | 3145862 / 3145885 |
| Rust → Go | 3145865 / 3145892 | 3145832 / 3145851 |
| Go → Rust | 4194380 / 4194411 | 4194379 / 4194392 |
| Rust → Rust | 3145886 / 3145903 | 3145837 / 3145846 |

Every receiver matched the exact history including distinct binary results,
returned Completed with next ID 21 and had zero pending activity rows. Both
duplicate deliveries left stored rows unchanged, including after workflow ID
reuse by a newer run. Every reconnect reached readiness.

## Delayed bootstrap after buffering two activity results

[Focused Actions run 53072444344](https://github.com/auenkr/temporal-rs/actions/runs/53072444344)
passed all eight isolated cases at `53e0fd837` against Go `6f1263af4`.
Use `low-bootstrap-{completed,rust-completed,rust-pair-completed}-activity-parallel-interleaved-buffered-{2to4,4to2}`.

Schedule 7 completed first. The worker held the workflow task started at 11
while completing schedules 6 and 5. Describe reported two started activities
before those completions and zero pending afterward. Visible history still
ended at 11. Decoding PostgreSQL buffered_events showed two start/result
pairs with negative IDs, the expected schedule links and distinct binary
results. Completing the held task cleared the buffer.

The flush put both starts before both completions. Task completion 12 was
followed by starts 13 and 14 for schedules 6 and 5, then results 15 and 16.
Match results by schedule and assigned start ID across the entire flush.
The next workflow task was 17/18/19 and workflow completion was 20. The
Rust validator consumes each outstanding schedule once and checks the
workflow task links. Ownership and root restrictions are unchanged.

| Sender → receiver | 2→4 target / reconnect LOW | 4→2 target / reconnect LOW |
| --- | --- | --- |
| Go → Go | 3145814 / 3145845 | 3145814 / 3145837 |
| Rust → Go | 3145830 / 3145857 | 3145849 / 3145858 |
| Go → Rust | 4194377 / 4194394 | 4194379 / 4194392 |
| Rust → Rust | 3145834 / 3145851 | 3145833 / 3145842 |

All receivers matched the exact history and binary results, reported next ID
21 and Completed, and had zero pending activity rows. Two duplicate snapshots
preserved row versions and the newer current run after ID reuse. All regained
readiness after reconnect. This covers first-attempt successes flushed by a
command-free task. Mixed buffered event types and retries remain unverified.

## Mixed buffered signals and activity results

[Focused Actions run 53073598308](https://github.com/auenkr/temporal-rs/actions/runs/53073598308)
passed all eight isolated cases at `6e32c6c11` against Go `6f1263af4`.
Select `low-bootstrap-{completed,rust-completed,rust-pair-completed}-activity-parallel-interleaved-buffered-mixed-{2to4,4to2}`.

While the workflow task started at 11 ran, the worker sent a distinct client
signal before each of the two remaining completions. PostgreSQL held six
negative-ID events in two signal/start/result groups. Visible history ended
at 11 and no activities remained pending. Task completion 12 cleared the
buffer. Both implementations preserved the relative order of the signals
and starts at 13–16, then emitted results 17 and 18 for schedules 6 and 5
with start IDs 14 and 16. The final task was 19/20/21 and close was 22.

Split the flush at the first completion. Validate each signal using the
existing origin checks and pair each result with a unique start by schedule
ID. Require the signal count and request IDs to match history and restore
the deduplication set on the receiver. Ownership and linkage checks remain
in force. The eval covers client signals and first-attempt successes, leaving
external workflow signals and retries in a mixed buffer unverified.

| Sender → receiver | 2→4 target / reconnect LOW | 4→2 target / reconnect LOW |
| --- | --- | --- |
| Go → Go | 3145864 / 3145885 | 3145892 / 3145915 |
| Rust → Go | 3145833 / 3145850 | 3145854 / 3145873 |
| Go → Rust | 4194382 / 4194409 | 4194381 / 4194394 |
| Rust → Rust | 3145853 / 3145880 | 3145818 / 3145827 |

All receivers returned exact binary payloads and history, Completed and next
ID 23. Database mutable state retained both signal IDs with no buffered events,
pending activities or scheduled workflow task through both duplicate deliveries.
Stored rows and the newer current run survived replay. Reconnect readiness
passed in every case.

## Retried activity in a mixed signal buffer

[Focused Actions run 53075383396](https://github.com/auenkr/temporal-rs/actions/runs/53075383396)
passed all eight isolated cases at `420031816` against Go `6f1263af4`.
Select `low-bootstrap-{completed,rust-completed,rust-pair-completed}-activity-parallel-interleaved-buffered-mixed-retry-{2to4,4to2}`.

With task 11 held and the first signal buffered, the worker failed schedule
6 on attempt one. `mixed-retry-worker` polled the same activity, execution
and input with a new token on attempt two. The persisted start and flushed
event 14 both carried the exact `TransientMixed` application failure,
including source, run-specific message and binary details. No terminal
activity failure was emitted. Keep each outstanding schedule's retry policy
until its result arrives. Check the attempt limit and non-retryable error
types against that schedule even when several other events intervene.

All senders persisted six events and reported zero pending activities before
flush. Signals 13 and 15 alternated with starts 14 and 16. Results 17 and 18
linked to schedules 6 and 5 respectively, followed by task 19 and close 22.
Both signal request IDs, exact payloads and all 22 events survived bootstrap
and two duplicate deliveries. Receivers reported Completed, next ID 23 and
no pending work. Replay preserved the newer current run and row versions.
All reconnects reached readiness. Ownership and linkage guards are unchanged.
This case covers a single retryable application failure. Timeout retries and
attempts beyond two remain outside the validated path.

| Sender → receiver | 2→4 target / reconnect LOW | 4→2 target / reconnect LOW |
| --- | --- | --- |
| Go → Go | 3145893 / 3145910 | 3145847 / 3145870 |
| Rust → Go | 3145843 / 3145870 | 3145824 / 3145833 |
| Go → Rust | 4194387 / 4194414 | 4194387 / 4194400 |
| Rust → Rust | 3145845 / 3145862 | 3145840 / 3145859 |

## Mixed buffer with a real heartbeat timeout on attempt two

[Focused Actions run 53076856806](https://github.com/auenkr/temporal-rs/actions/runs/53076856806)
passed eight isolated cases at `f0334633c` against Go `6f1263af4`. Select
`low-bootstrap-{completed,rust-completed,rust-pair-completed}-activity-parallel-interleaved-buffered-mixed-retry-heartbeat-{2to4,4to2}`.

Schedule 6 used three attempts and a four-second heartbeat timeout. With
task 11 held and the first signal buffered, attempt one failed with the
binary TransientMixed application failure. Attempt two sent one binary
heartbeat and stopped responding. The server timer triggered the retry.
PostgreSQL activity_info_maps showed the application failure on attempt two
and the Server failure `activity Heartbeat timeout` on attempt three. Both
reads retained exact heartbeat details and a heartbeat timestamp. Attempt
three received the same bytes with its new token. The retry timeout itself
has no embedded heartbeat details. The final start only records the latest
failure, so checking the earlier database state is essential.

The buffered start and event 14 recorded attempt three by mixed-heartbeat-worker
with the Heartbeat timeout. Rust checks the schedule's heartbeat configuration,
attempt limit and retry exclusions. No terminal activity failure or timeout
appeared. The six-event flush preserved both signal IDs and linked results.
Each receiver matched all 22 events, next ID 23, Completed and no pending
work. Two duplicate deliveries preserved stored rows and the newer current
run. Every reconnect reached readiness. Ownership guards remain unchanged.
This covers the parallel activity path with a heartbeat timeout as the latest
failure. Other timeout kinds and later attempts remain unverified.

| Sender → receiver | 2→4 target / reconnect LOW | 4→2 target / reconnect LOW |
| --- | --- | --- |
| Go → Go | 3145835 / 3145852 | 3145835 / 3145854 |
| Rust → Go | 3145835 / 3145862 | 3145835 / 3145844 |
| Go → Rust | 4194399 / 4194416 | 4194399 / 4194408 |
| Rust → Rust | 3145871 / 3145888 | 3145851 / 3145870 |

## Workflow handles exhausted activity retries

[Focused Actions run 53078093410](https://github.com/auenkr/temporal-rs/actions/runs/53078093410)
passed all eight isolated cases at `19b4ccf02` against Go `6f1263af4`.
Select `low-bootstrap-{completed,rust-completed,rust-pair-completed}-activity-retry-exhausted-{2to4,4to2}`.

Both attempts returned retryable application failures. Schedule 5 permitted
two attempts. Start 6 carried the first failure in LastFailure and identified
the second worker. Failure 7 linked to 5 and 6 with MaximumAttemptsReached.
The final failure contained distinct binary details and a worker-supplied
UpstreamFailure cause. The workflow checked that exact failure on its next
poll and returned the cause's binary details as its recovery result at 11.
The earlier attempt's failure and the final error's nested cause are separate.

Rust checks the attempt against the original policy, retryability, terminal
retry state, activity links and following workflow task before accepting the
handled failure. Ownership and linkage guards are unchanged. This covers a
single activity exhausting two attempts with application errors. Timeout
exhaustion and unhandled workflow failures are outside this case.

| Sender → receiver | 2→4 target / reconnect LOW | 4→2 target / reconnect LOW |
| --- | --- | --- |
| Go → Go | 3145814 / 3145831 | 3145838 / 3145861 |
| Rust → Go | 3145814 / 3145841 | 3145794 / 3145803 |
| Go → Rust | 4194358 / 4194375 | 4194358 / 4194371 |
| Rust → Rust | 3145814 / 3145831 | 3145794 / 3145803 |

All receivers matched the full history and payloads, reported Completed and
next ID 12, and had no pending activities, workflow tasks or buffered events.
Both duplicate deliveries preserved stored rows and the newer current run
after ID reuse. Reconnect readiness passed for every pairing.

## Exhausted activity propagates to a failed workflow

[Focused Actions run 53078994157](https://github.com/auenkr/temporal-rs/actions/runs/53078994157)
passed all eight isolated cases at `2b9030974` against Go `6f1263af4`. Select
`low-bootstrap-{completed,rust-completed,rust-pair-completed}-activity-retry-exhausted-propagate-{2to4,4to2}`.
The completed prefix selects the existing activity suite. The propagate
suffix makes the workflow fail instead of returning a recovery result.

Activity failure 7 reported MaximumAttemptsReached for schedule 5 and start
6. The worker received that failure and wrapped it in ActivityFailureInfo.
Workflow failure 11 referenced task completion 10, reported RetryPolicyNotSet
and had no successor. The receiver checks the wrapper's activity ID, type,
worker identity, schedule, start, retry state and exact nested cause against
the prior activity events. The binary TransientBootstrap and UpstreamFailure
details survive intact. The first attempt's failure remains on start 6.

The delayed root exception retains the ownership, failover and linkage gates.
This failed case covers one exhausted activity, no signals and no workflow
retry policy. It does not establish recovery for a retrying workflow chain.

| Sender → receiver | 2→4 target / reconnect LOW | 4→2 target / reconnect LOW |
| --- | --- | --- |
| Go → Go | 3145814 / 3145835 | 3145794 / 3145817 |
| Rust → Go | 3145810 / 3145837 | 3145814 / 3145823 |
| Go → Rust | 4194358 / 4194379 | 4194358 / 4194371 |
| Rust → Rust | 3145864 / 3145881 | 3145831 / 3145840 |

Every receiver matched all 11 events and returned Failed with next ID 12.
No pending work remained. Two duplicate deliveries preserved row versions,
the failed history and the newer current run after workflow ID reuse. All
eight cases regained readiness on reconnect.

## Delayed workflow retry after exhausted activity attempts

[Focused Actions run 53080226636](https://github.com/auenkr/temporal-rs/actions/runs/53080226636)
passed all eight isolated cases at `f841c3a2f` against Go `6f1263af4`.
Select `low-bootstrap-{completed,rust-completed,rust-pair-completed}-activity-retry-exhausted-propagate-chain-{2to4,4to2}`.

The activity exhausted two attempts. Workflow failure 11 wrapped the exact
activity failure and binary upstream cause, reported InProgress and named
the successor. The next run started on attempt two with Retry initiator,
one-second backoff, matching policy, first and previous run IDs and exact
continued failure. Its task completed with a distinct binary result at event 5.

The relay withheld ten HIGH history tasks per case, tracking each run's tip
separately including the new-run batch. Both forced LOW snapshots were held
until promotion with neither run in receiver SQL. Use the second LOW task
as the readiness target. Install the linked failed predecessor with
BypassCurrent. The completed retry requires the stored predecessor, matching
forward link, version, failure and policy before BrandNew creation. Both
require no competing current owner and immediate prior namespace ownership
for delayed delivery. Successor-first recovery is outside this evidence.

| Sender → receiver | 2→4 target / reconnect LOW | 4→2 target / reconnect LOW |
| --- | --- | --- |
| Go → Go | 3145888 / 3145919 | 3145837 / 3145850 |
| Rust → Go | 3145867 / 3145894 | 3145817 / 3145826 |
| Go → Rust | 4194381 / 4194398 | 4194381 / 4194394 |
| Rust → Rust | 3145853 / 3145880 | 3145817 / 3145826 |

All receivers matched both histories and database statuses with no pending
activities, buffered events or workflow tasks. Current-only reads returned
the completed successor. Replaying each captured snapshot before and after
workflow ID reuse preserved row versions, both histories and the newer owner.
Every reconnect regained readiness. Longer chains remain unverified.

## Successor-first delayed workflow retry

[Focused Actions run 53082685458](https://github.com/auenkr/temporal-rs/actions/runs/53082685458)
passed all eight isolated cases at `6e7a12900` against Go `6f1263af4`.
Select `low-bootstrap-{completed,rust-completed,rust-pair-completed}-activity-retry-exhausted-propagate-chain-tail-first-{2to4,4to2}`.

Generate the forced successor LOW snapshot first. Wait for the relay to
capture its frame before requesting the predecessor. This preserves source
task ID and watermark order and ensures the two snapshots cannot share a
frame. After promotion release through the successor, keeping the predecessor
frame blocked. Every receiver showed the completed successor as current with
its exact five events and predecessor SQL counts `0|0|0`. Only then send the
second release byte. Use the later predecessor task as the readiness target.
This tests delivery order across runs, with no stream cursor manipulation.

Rust previously required a local predecessor. When absent, fetch its bounded
raw history from the source, validate the branch, contiguous IDs, version,
exhausted activity chain, forward link, retry policy and exact continued
failure before installing the successor. The source history must remain
readable. A late predecessor uses BypassCurrent. The permitted existing owner
is its named completed retry, with matching direct ancestry, version, policy
and failure. Competing owners, gap traversal and reset ancestry are excluded.

| Sender → receiver | 2→4 target / reconnect LOW | 4→2 target / reconnect LOW |
| --- | --- | --- |
| Go → Go | 3145837 / 3145854 | 3145841 / 3145864 |
| Rust → Go | 3145867 / 3145884 | 3145871 / 3145880 |
| Go → Rust | 4194381 / 4194398 | 4194381 / 4194404 |
| Rust → Rust | 3145833 / 3145860 | 3145851 / 3145860 |

After the delayed predecessor arrived, the 11-event failed history and
five-event completed history matched exactly. The successor remained current
until ID reuse. Replaying both snapshots before and after reuse preserved
row versions and current history. Pending work drained and reconnect passed
in all cases. This covers two runs and separate ordered LOW frames. Concurrent
installation and longer chains remain unverified.

## Three retry runs delivered newest, oldest, middle

The opt-in `-propagate-chain-tail-first-three-` choices extend `561c78737`.
[Go receivers](https://github.com/auenkr/temporal-rs/actions/runs/53083878093)
ran `efbc730d4` and [Rust receivers](https://github.com/auenkr/temporal-rs/actions/runs/53084112617)
ran `85894bbc9`. All eight isolated jobs passed. The final LOW task is the
middle snapshot. Use its ID for readiness even though the marker identifies
the workflow by its oldest run.

| Sender → receiver | 2→4 target / reconnect LOW | 4→2 target / reconnect LOW |
| --- | --- | --- |
| Go → Go | 3145863 / 3145879 | 3145885 / 3145898 |
| Rust → Go | 3145839 / 3145866 | 3145859 / 3145868 |
| Go → Rust | 4194403 / 4194420 | 4194403 / 4194426 |
| Rust → Rust | 3145859 / 3145876 | 3145876 / 3145895 |

The first failure propagates the exhausted activity. The second carries a
retryable application failure with binary details and the first failure as
its cause. Attempt three succeeds. Each LOW frame is generated after capture
of its predecessor in delivery order, then released separately. The receiver
held only the completed run first, then also the exact noncurrent oldest
history while the middle was absent. After the final release the histories
matched all 11, 5 and 5 events, including both continued failures and forward
links. The completed run stayed current until ID reuse. Replaying each snapshot
before and after reuse preserved storage row versions and current history.
Pending work drained, the disconnected stream failed readiness and the fresh
stream covered the target on both priorities.

Rust previously required a direct link from the oldest failure to attempt two
as owner. The three-attempt path reads bounded, same-version source histories
before accepting the terminal snapshot. For the late oldest run it checks the
actual completed owner's start and proves the missing middle against both
adjacent failures and policies. The late middle requires the stored root and
its named completed owner. Both late writes bypass current. These results
require readable source histories, a single owner and the tested delivery
order. Concurrent owners and longer chains remain outside this coverage.

## Transient middle history outage during newest, oldest, middle delivery

The opt-in `-tail-first-three-outage-` cases return gRPC Unavailable only for
raw V2 reads of the captured middle run. Restore access after a failed read,
receiver row checks and a sample of the blocked reader. Require a successful
nonempty source response before continuing. No task or watermark is synthesized.

[First matrix](https://github.com/auenkr/temporal-rs/actions/runs/53085048652)
`c8c4f3278` passed all four Go receivers. Go first requested the middle run
when applying its own frame (exclusive end 6). The newest stayed current,
the oldest matched exactly and the middle remained absent. Each job observed
two unavailable responses before recovery. The four Rust jobs exposed a
fixture assumption that the stream had to stay live. Rust stopped before
acknowledging the newest task while looking up its predecessor (end 0).
The durable cursor never passed that task and all three runs were absent.

[Rust receiver rerun](https://github.com/auenkr/temporal-rs/actions/runs/53085830087)
`30942b885` passed all four. Preserve the maximum observed LOW across stream
changes, since the live acknowledgement resets on disconnect. Check the
original run and task IDs on redelivery. Replacement streams may coalesce
frames, so gate bounded import reads separately from unbounded ancestry reads.
Each job observed one unavailable response and all three original task IDs
on a replacement stream. No production Rust change was required.

| Sender → receiver | 2→4 blocked / final target / reconnect LOW | 4→2 blocked / final target / reconnect LOW |
| --- | --- | --- |
| Go → Go | 3145883 / 3145883 / 3145910 | 3145909 / 3145909 / 3145922 |
| Rust → Go | 3145855 / 3145855 / 3145872 | 3145839 / 3145839 / 3145848 |
| Go → Rust | 4194401 / 4194403 / 4194430 | 4194401 / 4194403 / 4194412 |
| Rust → Rust | 3145837 / 3145839 / 3145866 | 3145873 / 3145875 / 3145894 |

All eight recovered exact 11/5/5-event histories and links, drained pending
work and preserved current ownership through duplicate replay before and after
ID reuse. Stale streams failed readiness and fresh streams covered the final
target. These isolated sequential-owner cases cover transient Unavailable,
not permanent history loss or concurrent owners.

## Graceful receiver replacement with middle history unavailable

[Actions 53086765088](https://github.com/auenkr/temporal-rs/actions/runs/53086765088)
passed all eight isolated jobs at `feeb66d5a`. Use `-three-outage-swap-go-`
or `-three-outage-swap-rust-` for the replacement. The sender stays Rust.
`completed` starts with a Go receiver and `rust-pair-completed` with Rust.
The receiver receives SIGTERM, exits successfully and loses its stream before
the next verified executable starts on the same database with a new PID.

The table records the actual source shard 1 reader cursor before shutdown
(equal to the stopped sample), while the replacement still encounters the
outage, the replacement's blocked task ID, and the reconnect LOW watermark.
A cursor equal to a task ID still leaves that task outstanding.

| Receiver | Layout | Before / stopped | Replacement | Blocked | Reconnect LOW |
| --- | --- | --- | --- | --- | --- |
| Go → Go | 2→4 | 3145856 | 3145859 | 3145859 | 3145876 |
| Go → Go | 4→2 | 3145890 | 3145893 | 3145893 | 3145902 |
| Go → Rust | 2→4 | 3145854 | 3145855 | 3145855 | 3145872 |
| Go → Rust | 4→2 | 3145859 | 3145859 | 3145859 | 3145868 |
| Rust → Go | 2→4 | 3145872 | 3145872 | 3145875 | 3145892 |
| Rust → Go | 4→2 | 3145856 | 3145858 | 3145859 | 3145868 |
| Rust → Rust | 2→4 | 3145856 | 3145856 | 3145857 | 3145886 |
| Rust → Rust | 4→2 | 3145870 | 3145870 | 3145871 | 3145882 |

Go initially stored the completed newest run as current and the exact oldest
history as noncurrent. Both replacements retained them. Rust initially left
all runs absent. Rust replacements stayed blocked on the newest task, while
Go replacements installed the newest and oldest before blocking on the middle.
The original newest IDs for Rust → Go were 3145873 and 3145857 respectively.

Recovery was automatic. The relay observed the original blocked ID on a new
source stream and a new failed middle read before restoration. It gated import
order and availability without resubmitting tasks, changing ACKs or injecting
captured snapshots. Only after normal catch-up did the fixture explicitly
replay duplicate RPCs before and after ID reuse. All jobs matched the 11/5/5
events and links, preserved current ownership, drained work, rejected stale
readiness and reconnected. No production change was needed. The swap is
sequential and graceful. Concurrent ownership and permanent loss are untested.

## Fixed pinned Go sender during graceful receiver replacement

[Actions 53088106960](https://github.com/auenkr/temporal-rs/actions/runs/53088106960)
passed all eight jobs at `0760fb0ad` with Go submodule
`6f1263af4e13f70502187053004d4680d582e043`. Choose the `-go-source-` suffix
before the layout in the outage swap options. `completed` starts the receiver
on Go, `rust-completed` on Rust. Both use `immediate-gap-go` and leave the
sender in place. The harness checks the Go executable and unchanged sender PID
before the retry chain, during the outage, after replacement and on reconnect.

The first two numeric columns are persisted source reader observations.
Shutdown left the prior cursor unchanged in every job. The blocked column
identifies the task pending at the replacement before source restoration.

| Receiver | Layout | Before / stopped | Replacement | Blocked | Reconnect LOW |
| --- | --- | --- | --- | --- | --- |
| Go → Go | 2→4 | 3145861 | 3145863 | 3145863 | 3145890 |
| Go → Go | 4→2 | 3145857 | 3145859 | 3145859 | 3145878 |
| Go → Rust | 2→4 | 3145839 | 3145839 | 3145839 | 3145856 |
| Go → Rust | 4→2 | 3145839 | 3145839 | 3145839 | 3145862 |
| Rust → Go | 2→4 | 3145861 | 3145861 | 3145863 | 3145884 |
| Rust → Go | 4→2 | 3145861 | 3145862 | 3145863 | 3145872 |
| Rust → Rust | 2→4 | 3145883 | 3145883 | 3145883 | 3145906 |
| Rust → Rust | 4→2 | 3145903 | 3145903 | 3145903 | 3145924 |

Both senders showed the same visibility and recovery behavior. Go receivers
kept the newest current and the oldest noncurrent across both replacements.
Rust initially left all three absent. Rust → Rust remained blocked on the
newest, while Rust → Go received original task 3145861 in both layouts and
installed the newest and oldest before stalling on the middle. Neither the
wire LOW nor the persisted cursor passed the blocked task. The new stream
redelivered the original ID automatically with the source still unavailable.
The fixture gated availability and import order. Explicit duplicate RPCs ran
only after catch-up, before and after ID reuse. Exact 11/5/5-event histories,
links, pending-work drain, stale rejection and reconnect passed. This adds
sequential coverage to Rust-sender run 53086765088 without a production fix.

## Sequential replacement of both History roles during the outage

[Actions 53089347544](https://github.com/auenkr/temporal-rs/actions/runs/53089347544)
passed 12 isolated jobs at `75b0c0a49`. Select `-source-both-sender-first-`
or `-source-both-receiver-first-` before the unequal layout. Both roles
change in the indicated direction. Go → Go is the process restart control.
Each old executable was verified and reaped after SIGTERM before launching
its replacement. The first replacement had to demonstrate recovery of the
blocked task while the outage continued before the second role could stop.

For each handoff, clear relay observations after exit and require the original
blocked task ID on a stream newer than the cutoff. The source reader alone
redelivers tasks. The relay gates import order and middle-history availability.
No snapshot reinjection, cursor adjustment or task regeneration assists
recovery. Explicit duplicate RPCs run only after normal catch-up.

The two persisted columns are the source reader after each replacement,
with middle history still unavailable. The two blocked IDs follow the same
order. A cursor equal to an ID keeps the task outstanding.

| Both roles | First | Layout | Persisted 1 | Persisted 2 | Blocked 1 / 2 | Reconnect LOW |
| --- | --- | --- | --- | --- | --- | --- |
| Go → Go | sender | 2→4 | 3145861 | 3145863 | 3145863 / 3145863 | 4194304 |
| Go → Go | sender | 4→2 | 3145837 | 3145839 | 3145839 / 3145839 | 4194308 |
| Go → Go | receiver | 2→4 | 3145859 | 3145859 | 3145859 / 3145859 | 4194304 |
| Go → Go | receiver | 4→2 | 3145863 | 3145863 | 3145863 / 3145863 | 4194308 |
| Go → Rust | sender | 2→4 | 3145927 | 3145929 | 3145929 / 3145929 | 4194304 |
| Go → Rust | sender | 4→2 | 3145861 | 3145862 | 3145863 / 3145863 | 4194304 |
| Go → Rust | receiver | 2→4 | 3145883 | 3145883 | 3145883 / 3145883 | 4194304 |
| Go → Rust | receiver | 4→2 | 3145857 | 3145858 | 3145859 / 3145859 | 4194304 |
| Rust → Go | sender | 2→4 | 3145886 | 3145888 | 3145887 / 3145889 | 4194308 |
| Rust → Go | sender | 4→2 | 3145836 | 3145838 | 3145837 / 3145839 | 4194308 |
| Rust → Go | receiver | 2→4 | 3145872 | 3145872 | 3145873 / 3145873 | 4194308 |
| Rust → Go | receiver | 4→2 | 3145858 | 3145858 | 3145859 / 3145859 | 4194308 |

Go starts with the newest current and the oldest noncurrent. Like the Go
control, Go → Rust preserved both across either order. Rust initially had no
runs. Replacing only its sender left the newest blocked. The Go receiver
then installed newest and oldest and stalled on the middle. In receiver-first
order that transition occurred before the sender swap. Wire LOW and persisted
progress never passed the outstanding task. All jobs recovered exact 11/5/5
events and links, preserved current history through duplicate replay and ID
reuse, drained pending work, rejected stale readiness and reconnected. No
production change was needed. Concurrent owners remain outside this evidence.

## Opposite-direction handoffs and Rust restart controls

[Actions 53092360581](https://github.com/auenkr/temporal-rs/actions/runs/53092360581)
passed 12 isolated cases at `238574e47`. The `-cross-` choices send the two
roles to opposite languages. The `rust-pair` choice with `swap-rust-rust-source`
restarts both Rust processes. Each row names the sender first in each pair.
Persisted values and blocked IDs follow the actual order of handoffs.

| Sender/receiver | First | Layout | Persisted 1 / 2 | Blocked 1 / 2 | Reconnect LOW |
| --- | --- | --- | --- | --- | --- |
| Go/Rust → Rust/Go | sender | 2→4 | 3145881 / 3145882 | 3145881 / 3145883 | 4194304 |
| Go/Rust → Rust/Go | sender | 4→2 | 3145837 / 3145838 | 3145837 / 3145839 | 4194304 |
| Go/Rust → Rust/Go | receiver | 2→4 | 3145903 / 3145903 | 3145905 / 3145905 | 4194304 |
| Go/Rust → Rust/Go | receiver | 4→2 | 3145884 / 3145885 | 3145885 / 3145885 | 4194304 |
| Rust/Go → Go/Rust | sender | 2→4 | 3145909 / 3145909 | 3145909 / 3145909 | 4194308 |
| Rust/Go → Go/Rust | sender | 4→2 | 3145859 / 3145859 | 3145859 / 3145859 | 3145860 |
| Rust/Go → Go/Rust | receiver | 2→4 | 3145855 / 3145855 | 3145855 / 3145855 | 4194304 |
| Rust/Go → Go/Rust | receiver | 4→2 | 3145889 / 3145889 | 3145889 / 3145889 | 4194308 |
| Rust/Rust → Rust/Rust | sender | 2→4 | 3145872 / 3145872 | 3145873 / 3145873 | 4194304 |
| Rust/Rust → Rust/Rust | sender | 4→2 | 3145836 / 3145836 | 3145837 / 3145837 | 4194304 |
| Rust/Rust → Rust/Rust | receiver | 2→4 | 3145852 / 3145852 | 3145853 / 3145853 | 4194304 |
| Rust/Rust → Rust/Rust | receiver | 4→2 | 3145870 / 3145870 | 3145871 / 3145871 | 4194304 |

All 24 handoffs verified the old executable and clean exit before starting its
replacement. Each required the original outstanding ID on a newer stream while
middle history remained unavailable. The fixture gated reads without injecting
tasks or advancing cursors. The Go receiver could install the newest and oldest
while the Rust receiver initially left all runs absent. A Rust replacement
preserved both runs already installed by Go. All-Rust controls kept all three
absent until restoration. Wire LOW and persisted ACKs stayed at or below the
outstanding ID. The 4→2 Rust/Go sender-first case reconnected with LOW only one
past the final target, even though HIGH was 4194304. Check both independently.

All cases recovered exact 11/5/5-event histories and links, preserved the
current run through duplicate replay and ID reuse, drained work and rejected
stale readiness before reconnect. No production change was needed. This covers
sequential ownership and transient source unavailability only.

## Unrelated LOW progress while middle history is unavailable

Use `-first-progress-` choices for the two opposite-direction migrations and
Go restart control, both orders and both layouts. Pre-create two independent
three-event terminated histories and withhold their normal HIGH deliveries.
After both sequential handoffs and before restoring the missing middle, use
the source Admin API to enqueue each forced LOW once. Pair 1 shares both
shards with the blocked workflow. Pair 2 shares neither. Check exact current
history independently of fresh wire and durable reader coverage. Task IDs may
coincide across readers and must be interpreted per pair.

[Baseline 936d0af08](https://github.com/auenkr/temporal-rs/actions/runs/53093888956)
completed all 12 scenarios. Two Rust receiver jobs subsequently failed artifact
upload because their names exceeded 256 characters. The progress-only prefix
was shortened. All eight final Go receivers showed both probes before restore.
All four final Rust receivers received the same-pair task but left it absent
through the roughly 8–9 second observation. Pair 2 was visible and covered in
all 12. All recovered after restoration. This isolates a same-pair delay.

[Focused Rust receiver rerun 501b20fbc](https://github.com/auenkr/temporal-rs/actions/runs/53095805521)
passed all four with both probes required visible during the outage. On a
transient Unavailable from delayed forced LOW import, Rust now allows up to
two seconds to encounter one unrelated delayed snapshot in the same namespace.
It skips further snapshots of the blocked workflow for source redelivery and
publishes no new cursor before reconnect. Existing ownership, mapping, source
and branch validation still apply. This is bounded progress for one independent
workflow. It does not establish fairness for a backlog or for other task types.

| Layout | First | First observed same-pair visibility (ms) | Held durable 1 | Held durable 2 | Reconnected durable 1 |
| --- | --- | --- | --- | --- | --- |
| 2→4 | sender | 2354 | 3145853 | 4194305 | 4194305 |
| 2→4 | receiver | 97 | 3145903 | 4194305 | 4194309 |
| 4→2 | sender | 123 | 3145853 | 4194305 | 4194309 |
| 4→2 | receiver | 113 | 3145889 | 4194305 | 4194305 |

Times are polling observations after enqueue, not service latencies. Both
probe IDs were 4194304 on separate queues. Pair 1 stayed pinned at the missing
middle while pair 2 advanced. The disconnected Rust stream had no fresh wire
ACK at the final outage sample. After restoration both readers covered their
own tasks and both histories matched before and after relay reconnect. The
11/5/5 retry chain, duplicate replay across ID reuse and drain also passed.

## Eight unrelated delayed LOW workflows on the blocked shard pair

Branch `t3/appointy-history-low-backlog` starts at batch 11
`52050a59d6000f02494306739e541dd0c78eb695`. The opt-in `-first-progress-b8-`
cases interleave one separate-pair control after the first of eight same-pair
workflows. Each has a unique ID and termination reason. The relay withholds
ordinary HIGH history. After both sequential handoffs, the source generates
each LOW task once while the middle history is unavailable. The harness checks
strictly increasing same-pair IDs, exact current histories, and independent
wire and persisted reader coverage. Existing progress choices keep one probe
per pair.

[Baseline](https://github.com/auenkr/temporal-rs/actions/runs/53145516770)
at `8e5429f09a7128bccd29a968d0ec3ad7206b4536` passed both sender-first Go
controls. Both Rust receivers timed out at 1/8 after 90 seconds. On 2→4 the
last sample at 89777 ms still had cursor 3146005. On 4→2 the sample at
89249 ms had cursor 3145971. Both saw the last task 4194311 and the separate
reader at 4194305. Reconnecting after one success kept replaying the same
unacknowledged prefix.

[Focused verification](https://github.com/auenkr/temporal-rs/actions/runs/53146599363)
at `3b5f11ffb65fd20c1c4bf770024c35cd481d8449` passed the two failing cases
and eight additional cases. The two passing Go controls were retained from
baseline. Entries give the first complete 8/8 observation in milliseconds
after enqueue and the durable blocked cursor at that sample. These include
polling, separate-pair coverage and history reads, so they are not individual
import latencies. Roles are sender/receiver after replacement.

| Final roles | First replacement | 2→4 ms / cursor | 4→2 ms / cursor |
| --- | --- | --- | --- |
| Go/Go | Sender | 3785 / 3145997 | 3620 / 3145971 |
| Go/Go | Receiver | 1359 / 3145975 | 1432 / 3146041 |
| Rust/Go | Sender | 2426 / 3146002 | 1346 / 3145971 |
| Rust/Go | Receiver | 3796 / 3146021 | 1414 / 3145997 |
| Go/Rust | Sender | 2425 / 3146024 | 2731 / 3145967 |
| Go/Rust | Receiver | 2791 / 3145988 | 2608 / 3145971 |

Rust now shares the existing two-second admission window across independent
delayed snapshots in the same namespace, checking the deadline within batches
and after namespace lookup. Success never extends the deadline. An in-flight
write may finish. Further snapshots of the blocked workflow stay deferred.
No new ACK is sent until normal redelivery succeeds. All 12 passing cases
kept the blocked cursor at the missing middle while the separate reader
covered 4194304. After restoration and again after reconnect, both readers
covered every probe and all histories matched. The 11/5/5-event retry chain,
links, ID reuse, duplicate replay and drain passed.

This demonstrates progress for eight closed workflows behind one transient
failure. A longer prefix than fits the window may still delay its tail. It
does not establish unbounded fairness, concurrent ownership, multiple blocked
workflows or progress across other task types.

## Three independent unavailable LOW histories and a multi-window backlog

The optional `-first-progress-m3-` cases extend the eight-workflow test on
`24ba86dea312e5c0c068e8ff9a3925a6488519c5`. After both sequential handoffs,
keep the retry middle unavailable and independently reject raw reads for two
more terminated workflows on the same shard pair. Interleave 24 other closed
workflows and one separate-pair control. A 125 ms delay on the first raw page
of each successful same-pair probe requires at least three seconds of serial
reads, longer than the unchanged two-second admission window. The source
generates each probe once. The fixture never replays a probe to make progress.

[Baseline](https://github.com/auenkr/temporal-rs/actions/runs/53148963650)
at `39b5102bdaba387ef936a0de92c5e266070c1812` passed the 2→4 sender-first Go
control. The mixed case ending with a Rust receiver timed out. At 59037 ms
only the separate-pair control was visible. The first additional blocked
workflow had 30 failed reads and the second had zero. The receiver returned
on the second Unavailable, so it repeatedly missed the rest of the queue.

[Verification](https://github.com/auenkr/temporal-rs/actions/runs/53149804164)
at `37461bffa8319314eae443f7933a68872a759a75` passed all 11 remaining cases,
including the previous failure. Rust holds the first error and deadline and
tracks up to 32 failed workflow IDs within the validated namespace. Further
runs of any blocked workflow wait for normal redelivery. Subsequent failures
never extend the deadline. A full set, different namespace, non-delayed work
or incompatible task stops lookahead. No new ACK is sent while blocked.

First observed exact visibility of all 24 unaffected same-pair histories and
the covered control, in milliseconds after enqueue. These are polling samples,
not RPC latency measurements. The final roles are sender/receiver.

| Final roles | First replacement | 2→4 ms | 4→2 ms |
| --- | --- | --- | --- |
| Go/Go | Sender | 2224 | 2339 |
| Go/Go | Receiver | 2211 | 1167 |
| Rust/Go | Sender | 1318 | 1162 |
| Rust/Go | Receiver | 1255 | 2218 |
| Go/Rust | Sender | 9941 | 10201 |
| Go/Rust | Receiver | 8033 | 7359 |

For each stage the fixture compares the maximum wire LOW and actual durable
LOW scope against the earliest outstanding ID. First the retry middle pins
progress. Restore it and require exact chain histories and current visibility
while both additional workflows stay absent. The next ceiling is 4194304.
Restore that workflow, require its exact current history and keep 4194317
absent. Only then restore the last source. Durable progress may lag wire ACKs.
For example, the 2→4 sender-first Rust receiver sampled durable LOW 3146257,
3146258 and 3146258 across the stages, with final held wire LOW 4194317.
The separate reader covered its own task at 4194305. Both extra sources had
4–5 failed reads each for Rust receivers by the last held sample, versus 7–9
for Go. The fixture fails above 100 per source during these stages.

All 12 passing cases recovered all 26 same-pair probes through task 4194329,
with durable progress at least 4194330 before and after relay reconnect.
The retry chain retained exact 11/5/5 histories, links, current ownership,
duplicate safety across ID reuse and pending-work drain. Rust visibility
remained slower than Go. The 32-ID limit, unlimited backlog fairness, other
task types and concurrent owners were not tested.

## Delayed LOW imports across the 32-workflow boundary

Use the sender-first 2→4 m3-n31a, n32a, n33a and n64a cases in the manual
History early terminal resend workflow. Go is pinned at
`6f1263af4e13f70502187053004d4680d582e043`. Each isolated test uses sequential
owners. The control ends Go→Go and the mixed case ends Go→Rust. Count the
retry chain's missing middle as one blocked workflow. Gate N−1 more source
reads ahead of 24 healthy imports on the same shard pair. A separate pair
supplies the 25th healthy probe. Successful probe reads have a 125 ms delay.
Restore the middle, then the first half of the gated probes, then the rest.

[Baseline](https://github.com/auenkr/temporal-rs/actions/runs/53151674119)
at `8faf89c744fbeb3fc88b0253d88de9aad4f983e3` passed all Go controls.
Rust took 9365/5950 ms to observe all healthy probes at 31/32 and 6103/7324 ms
for the first restored group. At 33 and 64 only the separate pair progressed
within 60 seconds. Reconnecting at the tracking limit replayed the same prefix.

[First attempt](https://github.com/auenkr/temporal-rs/actions/runs/53152694860)
at `76bcd417d331245269c9199170c3e1ebad988dd5` reached the healthy tail at 64
but stalled at 29/57 during partial restoration. Go often sends one task per
frame. Joining only within a frame left those imports serial. The
[64 pilot](https://github.com/auenkr/temporal-rs/actions/runs/53153796623)
at `a396bb6be242b022ac17466cb4ac7b07b07d8218` passed after bounded read-ahead,
including the focused test for duplicate inserts and retention through 1024 IDs.

The stream retains 32 exact workflow IDs and two bits per overflow insertion
in a fixed 8192-bit filter. No eviction can let a later run bypass a failed
workflow. Collisions defer work until redelivery with a fresh seed. Read-ahead
stops at 128 frames or 1 MiB encoded plus the frame crossing the threshold.
This is not a heap-size bound. Check each original watermark and join at most
eight distinct delayed workflows in one namespace and version. Wait for all
writes before publishing progress. A failed group pins the ACK and starts
the two-second lookahead window. In-flight writes can finish beyond it.

[Remaining ten jobs](https://github.com/auenkr/temporal-rs/actions/runs/53154655465)
at `c99e6464391bf21fa5e49f87916ceecc9cef9ef7` all passed. The table combines
Go a (baseline) and b (first attempt at 64, remaining jobs otherwise), Rust c
(pilot at 64, remaining jobs otherwise) and d (remaining jobs). Each pair
lists individual observations in ms. Healthy measures first 25/25 after
enqueue, before the minimum eight-second hold ends. Restored measures time
from opening the first probe group until all expected histories match while
the second group stays gated. Both include polling and verification.
The final backlog timer starts after other waits and excludes part of recovery.

| Blocked | Go healthy | Rust healthy | Go restored | Rust restored |
| --- | --- | --- | --- | --- |
| 31 | 1286 / 1114 | 2473 / 5205 | 2466 / 4528 | 4750 / 5552 |
| 32 | 2152 / 1216 | 2681 / 4752 | 2330 / 4605 | 4966 / 5008 |
| 33 | 1108 / 2164 | 4020 / 5031 | 3384 / 4550 | 5228 / 5101 |
| 64 | 1121 / 1270 | 4916 / 4830 | 4630 / 3741 | 5340 / 6126 |

All 16 comparison cases kept sampled durable LOW and maximum observed wire
ACK at or below the earliest blocked task. The fixture checks every extra
gate was hit, allows at most 100 failed reads per gated probe, and checks
held runs are absent in executions and current_executions. After release,
54/55/56/87 same-pair probes respectively matched and durable progress covered
the final task before and after relay reconnect. The chain retained exact
11/5/5 histories, duplicate replay safety, ID reuse and drain.

Rust still trails Go. Two trials per size cannot characterize tail latency.
A saturated filter, slower reads or a longer prefix than the lookahead window
can still defer healthy work. This does not establish unbounded fairness,
other shard mappings, simultaneous owners or other replication task types.

## Profiling the 64-blocked healthy tail

[Baseline](https://github.com/auenkr/temporal-rs/actions/runs/53157160681)
`affa403545ae479d15e7deb39319e70efcdc0338` ran two Rust bursts, two Rust
wave cases, one Go burst and both Go wave cases. [Changed receiver](https://github.com/auenkr/temporal-rs/actions/runs/53158111753)
`c096915a58e118b284662e7a7889f87d025930a0` ran the second Go burst and
both repetitions of each changed Rust case. All 12 passed with the same
Go pin, sequential owners and 2→4 topology as above. Manual n64a selects
the burst and n64wave selects four groups of six with four-second holds
plus SQL and history checks between groups. Each sends 24 healthy tasks.

For burst index 87, join the LOW profile lines on run ID. The following
intervals in ms use the same runner's wall clock. Frame is generation request
start to first relay observation. Read is first frame to end of the injected
125 ms delay, including queueing and any replay. Observation is delay end to
the first exact 25/25 sample, including source work, writes and polling.
Healthy uses the existing timer starting after generation returns, so it
differs slightly from the sum. Restored uses the stage 2 timer above.

| Receiver | Frame | Read | Observation | Healthy | Restored |
| --- | --- | --- | --- | --- | --- |
| Go | 4 / 3 | 128 / 128 | 1090 / 1093 | 1218 / 1221 | 4709 / 4719 |
| Rust before | 1736 / 19 | 1655 / 4688 | 521 / 589 | 3906 / 5290 | 5789 / 4775 |
| Rust after | 8 / 9 | 1041 / 905 | 292 / 420 | 1335 / 1332 | 5646 / 5147 |

The baseline closed after six and five healthy reads respectively. Reopen
cost 1778 and 1729 ms, before the final frame in one case and after it in
the other. Empty lane updates broke up queued groups during live traffic.
With an existing blocked ACK, validate and consume those updates while
building the same bounded group. No task-bearing frame is skipped. No new
timer, retry, concurrency, buffer or checkpoint changes. The first changed
burst showed delay completions clustered in groups of 1, 8, 8 and 7.
Keep the reconnect cadence unchanged to avoid increasing retries elsewhere.
Go still starts the final read much sooner. The roughly one-second sampling
interval masks much of that difference. Partial recovery showed no clear gain.

Every wave run observed 6/6, 12/12 and 18/18 before the next arrival and
25/25 including the separate control before releasing the middle. Changed
Rust opened streams 21–24 at 15:27:26.660, 30.665, 34.687 and 38.693 UTC
in wavejoin. Healthy times after the last wave were 1183/1212 ms Go,
1240/1247 ms Rust before and 1272/1275 ms Rust after. Restored times were
5733/5819, 5035/5216 and 5472/5324 ms respectively. Changed wave cases
reached eight failed reads at most per extra gate by partial recovery.
All cases passed ACK bounds, the 100-read guard, exact chain order and
histories, ID reuse, duplicate replay, drain and 87/87 before and after
reconnect. These finite synthetic tests leave long outages, filter saturation,
larger histories, other task mixes, real network variance and concurrent
ownership changes unverified. Empty updates still require validation and
actual intervening tasks still break groups.

## Delayed LOW deadline starvation and complete catch-up

The receiver audit found a reproducible availability gap in the supported
forced LOW path. The stream pinned Unavailable but immediately exited on
DeadlineExceeded. The same blocked prefix could prevent all later unrelated
imports. Prioritize this over widening snapshot ownership rules because it
stalls otherwise supported histories and needs no new persistence semantics.

[Baseline and pinned Go controls](https://github.com/auenkr/temporal-rs/actions/runs/53159290873)
at `e834a5e2a172ed913f2c625b03860b61b786b866` used the preceding sender-first
2→4 sequential replacement cases with the same Go pin. Manual n64wavedl
returns DeadlineExceeded on even gated probe indices, Unavailable on the
others and the retry middle. The unchanged Rust receiver logged repeated
independent read deadlines about two seconds apart. It saw 0/6, 0/12 and
0/18 while wire and durable LOW stayed at 3147111. Both Go controls saw
6/6, 12/12 and 18/18. Ordinary n64wave passed on both receivers.

[Changed receiver](https://github.com/auenkr/temporal-rs/actions/runs/53160162923)
at `925eba0ca369c6c83169a540ce04ee4b3f8554c2` passed both deadline trials and
the ordinary control. Treat a delayed snapshot service deadline as an
unknown outcome. Block its workflow across run IDs and retain the original
error for stream replay. Only independent delayed IDs can proceed within
the existing two-second window, eight-write group and bounded read-ahead.
No extra RPC attempts or ACKs are issued by the error handler. The change
also covers service deadlines during apply. The experiment injected read
deadlines only, with no claim of testing a lost commit response.

Times in ms for the mixed-error cases, in trial order. First healthy is the
first exact local history observed among six, sampled about every 150 ms.
It and healthy read start at the first healthy enqueue and the latter
includes the four-wave schedule. Read means the last successful nonempty
terminal source page observed per cohort before cover, measured at the
relay before forwarding. Each restored cohort starts at its own release.
Cover includes fresh ACK, persisted progress and exact local histories.
Drain adds retry-chain verification, duplicate replay, ID reuse and pending
work checks. The subsequent reconnect is outside these timers.

| Interval | Go | Rust |
| --- | --- | --- |
| First healthy | 219 / 198 | 1944 / 423 |
| Last healthy read | 13452 / 13207 | 14147 / 13564 |
| First restored group read | 3614 / 4986 | 4011 / 4976 |
| Final restored group read | 4217 / 4931 | 3701 / 4555 |
| Final release to cover | 6872 / 6705 | 7158 / 7314 |
| Final release to drain | 7757 / 7455 | 7882 / 8178 |
| Middle release to drain | 13884 / 16686 | 17491 / 15523 |
| First healthy enqueue to drain | 36428 / 38753 | 39005 / 37822 |

Rust saw all 6, 12 and 18 at the successive holds. Maximum failed reads
per extra gate at partial recovery were 9/8 versus Go 12/13, within 100.
Both Rust trials covered 4194390 durably at 4194391 and verified 87/87
before and after reconnect with exact 11/5/5 retry histories. Ordinary
control final-release drain was 8605 ms Go, 7810 ms Rust before and 8626 ms
Rust after. First visibility remains variable and these samples do not
establish a throughput or latency guarantee.

Remaining receiver gaps include isolated lanes, non-forced or non-LOW
workflow snapshots, legacy mapped Verify DLQ and unsupported mapped task
kinds. Remote snapshot import also rejects some competing owners, forks,
mixed pending work and successor chains. These require separate fixtures
and validation. Real network partitions, simultaneous owners and unbounded
backlogs remain outside this sequential loopback experiment.

## Failed and canceled roots first delivered after failback

[Focused Actions comparison](https://github.com/auenkr/temporal-rs/actions/runs/53163051556)
passed both paths at `4b76b202302daedea1ec98b546e1ac341e2e693a`. Use the
two manual n64wavedlshape options with the same Go pin as above
(`6f1263af4e13f70502187053004d4680d582e043`).

Go SyncWorkflowState in service/history/ndc/workflow_state_replicator.go
checks completed execution state before handling existing or missing
executions. A failed or canceled status can still be a completed execution.
Rust already validates these task batches in RootBatch but excluded them
from delayed_root when the peer had just ceased to be active. This blocked
ordinary terminal workflows even though they needed no ancestry repair.

Allow a missing first-attempt root closed by failure (five events), direct
cancellation (five) or requested cancellation (six). Retain forced LOW
source identity, immediate prior namespace epoch, no current owner, batch
and task link checks. Exclude linked, forked, scheduled, retry, child,
pending-work and update cases from the new path. Check start ancestry,
a populated failure and no successor. Existing retry-chain rules still apply.

The 2→4 sender-first loopback fixture withholds ordinary HIGH history and
closes each shape twice on private queues, once behind a source gate
(indices 2–4) and once in the healthy tail (64–66). The control replaces Go
with Go. The mixed path replaces the Rust sender with Go and the Go receiver
with Rust, waiting for each old process to exit first. On both paths:

- The three wave holds saw 6/6, 12/12 and 18/18 with mixed DeadlineExceeded
  and Unavailable gates. Rust wire and durable LOW stayed at 3147136, Go
  at 3147123. Partial recovery reached 57/57 with a ceiling of 4194336.
  Rust wire/durable were 4194329/4194313 and Go 4194336/4194304. Maximum
  failed reads per extra gate were 8 and 12 respectively (limit 100).
- All 87 same-pair histories matched through 4194390. Durable next was
  4194391 before reconnect and 4194391 Rust or 4194395 Go afterward.
- Direct duplicate delivery of all six captured LOW snapshots left execution,
  current, history-tree and history-node row versions unchanged. Each had
  one execution and one current owner at the expected next event ID.
  Current histories matched the originals again after relay reconnect.
  The separate retry chain passed exact 11/5/5, duplicate, reuse and drain checks.

This run did not exercise longer canceled histories, arbitrary retries,
competing owners or pending work in the new shapes. Handover publication
was untouched. Its separate [marker comparison](https://github.com/auenkr/temporal-rs/actions/runs/53161392086)
is recorded in history-namespace-handover.md.

## Delayed cancellation after workflow tasks, timers and activities

Select either n64wavedlshapework case in History early terminal resend.
The 2→4 sequential sender-first replacements, Go pin
`6f1263af4e13f70502187053004d4680d582e043`, and deadline gates are the same
as the preceding comparison. The new cases use a private UUID task queue
per execution and suppress ordinary HIGH history and activity sync for
the synthetic probes so only forced LOW can install the missing run.

[First run](https://github.com/auenkr/temporal-rs/actions/runs/53164533599)
at `25f43a64b589a4885a580b17c1afec101dfa4c0c` caught a stale activity
transfer for schedule 13 when the final snapshot had no pending rows.
Go lost its setup stream before the comparison. Use closed-snapshot rebuild
even when the pending maps are empty. Ordinary event replay can dispatch
activity work before it sees the completion. Also withhold probe activity
sync on the isolated relay. [Both cases passed](https://github.com/auenkr/temporal-rs/actions/runs/53165734886)
at `7a16f4ded901f781a4c6eeb18a7e3da4edf3bc95`.

[Extended verification](https://github.com/auenkr/temporal-rs/actions/runs/53166551617)
at `86ea0d482512e7e26ed9e3f9b539fe0a0e96c753` passed both cases plus
the Rust timer identity, start-link and count rejection test. The Go
control and Rust receiver both saw the following behind gates and in
healthy traffic before and after reconnect.

- A forced intervening workflow task, fired timer, completed activity,
  cancellation request and canceled close yielded 20 events. The variant
  starting one more timer and scheduling a queued activity in the closing
  batch yielded 22. Validation follows task/batch links, request state and
  work counts across pages. These observed lengths are not admission rules.
- Exact current histories, execution identity, canceled status, next event,
  request flag, work counts, no buffered events or scheduled workflow task,
  and protobuf-equal pending activity and timer maps matched. SQL insert
  triggers recorded no activity transfer, activity timeout, retry timer or
  user timer for those runs. Duplicate RPCs on both sides of reconnect
  left execution, current, history tree and history node row versions intact.
- Both saw 6/6, 12/12 and 18/18 through the wave holds. At partial recovery
  the ceiling was 4194336. Rust wire/durable LOW was 4194329/4194313 and
  Go 4194336/4194316. Maximum failed reads per extra gate were 8 and 12.
  Both covered all 87 same-pair histories through 4194390 with durable next
  4194391 before reconnect and 4194395 afterward. The separate 11/5/5
  retry chain passed duplicate, reuse and drain checks.

The new path is limited to forced, unlinked, first-attempt canceled roots
from the immediately preceding owner. It handles sequential work cycles
and final-batch pending timers and unstarted activities. It does not cover
arbitrary parallel completions, already running pending activities, earlier
unresolved work, child or cron chains, competing owners, or all task types.
The SQL checks target stale activity and user-timer work, not every internal
queue insertion. No shared Worker or receiver retry behavior changed.

## Delayed cancellation with parallel results and earlier unresolved work

Use the n64wavedlshapeworkp sender-first options for pinned Go
`6f1263af4e13f70502187053004d4680d582e043` and the sequential mixed path.
The [baseline comparison](https://github.com/auenkr/temporal-rs/actions/runs/53167946943)
at `b92ae8636251c5e06daa11936d5bddfaaa3b87c0` passed Go and reproduced
Rust rejecting the parallel schedule as invalid cancellation history.
Rust stalled at 8/25 with all 63 extra gates observed. The [changed Rust
run](https://github.com/auenkr/temporal-rs/actions/runs/53168848553) at
`0fbbc85620e8706fd6740b68c926de8ae1c66c0e` passed the same workload and
both focused delayed_cancel_ tests. Go was not repeated after the Rust-only
change. The final commit applies the runner's formatting and restores manual
dispatch with the two additional opt-in choices.

The probes each use private activity queues. Complete the second activity
before the first while the next workflow task is pending, then request
cancellation. Cases 7 and 69 produced 23 events. Cases 8 and 70 also retained
a first-attempt transient activity start with a heartbeat, an unstarted
activity and an earlier timer, producing 26 events. One pair was gated and
one followed the 64 blocked workflows. The relay suppresses HIGH history
and activity sync for these synthetic workflows.

CancelReplay tracks the schedules awaiting results by event ID. Reuse the
parallel activity validator to check attempts and both links of each result.
Retain the actual workflow task schedule across results and cancellation.
Unresolved rows must match their original task batch and version. A transient
start requires a retry policy, worker identity, valid request UUID, ordered
schedule/start/heartbeat/close timestamps and heartbeat details. Reject a
start in the closing batch. Rebuild without dispatch and compare the complete
pending maps before writing. Count pending work across batches.

Both Go and changed Rust saw 6/6, 12/12 and 18/18 during the wave holds.
At partial recovery both reached 57/57 under the 4194336 ceiling. Go wire
and durable LOW were 4194307/4194307, Rust 4194329/3147664. Peak failed reads
per extra gate were 12 and 8 respectively. Both covered all 87 same-pair
histories through 4194390 with durable next 4194391 before and after relay
reconnect. Direct duplicate delivery on both sides of reconnect retained
exact histories, current ownership, unchanged SQL row versions and equal
activity and timer protobufs. Insert triggers saw no activity transfer,
activity retry/timeout or user timer for those runs. The retry chain still
passed exact 11/5/5, ID reuse and drain checks.

Scope remains forced delayed standalone canceled roots. Results are paired
start/completion batches before the next workflow task starts. Buffered
parallel completions during a running task, pending retries or backoff,
starts without heartbeat evidence and competing owners are not covered.
The trigger checks are limited to the listed task types.

## Delayed cancellation during activity retry backoff and buffered results

The two n64wavedlshapeworkp options now also cover probes 9 and 10 behind
the source gates and 71 and 72 in the healthy tail. Use the same isolated
2→4 sender-first sequential handoffs and Go pin
`6f1263af4e13f70502187053004d4680d582e043` as above.
The [Go control](https://github.com/auenkr/temporal-rs/actions/runs/53256016088)
passed at `2886695bfaf34ec190b11893da6046b01ce0b6c0`.
The [unchanged mixed receiver](https://github.com/auenkr/temporal-rs/actions/runs/53256224992)
at that same commit repeatedly rejected the pending cancellation activity.
It stalled at 10/25 with wire and durable LOW pinned at 3147995. This
blocked the combined case before isolating its flush on the baseline.
The [changed mixed run](https://github.com/auenkr/temporal-rs/actions/runs/53256171261)
passed at `14a351c3dc64ebd0ada42d9758cacc5043af4f2c` including all four
delayed_cancel_ tests.

Fail a heartbeating activity with a retryable application failure. Close
while attempt two is scheduled in the future. The source still has a
running activity, an unstarted activity and an earlier timer in addition
to the retry. This produced 27 events. For the 33-event variant a third
result triggers a workflow task. Poll it, complete second then complete
first while the task runs, finish the task and request cancellation.
The flush places both starts ahead of both results. Follow the live task
schedule and match each result to both schedule and assigned start IDs.
The event counts are observations only.

Validate backoff against close time, even if the retry is already due at
import. Require original schedule, worker, heartbeat, failure, attempt
limit and completion evidence with cleared start state. Rebuild compares
the full pending maps. Both runs matched exact ordered histories and
pending rows before and after reconnect. Duplicate RPCs preserved row
versions and ownership. The insert triggers saw no activity transfer,
activity timeout, retry timer or user timer for these runs.

Both saw 6/6, 12/12 and 18/18 with wire and durable LOW at the blocked
task (Go 3148041, Rust 3148052). At 57/57 the ceiling was 4194336,
Go wire/durable 4194311/4194311 and Rust 4194329/3148053. Peak failed
reads per extra gate were 12 and 8. Both saw 87/87 with durable next
4194391 before reconnect and 4194395 afterward. The 11/5/5 retry chain
passed duplicate, reuse and drain checks.

Scope remains forced standalone canceled roots from the preceding owner.
The fixture covers heartbeat-backed application failure backoff and a
command-free flush followed by cancellation. It does not establish retry
timeout, missing heartbeat, mixed signal/command flush, overlapping owner
or general task queue behavior.

## Retry without heartbeats, start-to-close timeout and commands during flush

Use both n64wavedlshapeworkp options with the same sequential 2→4 loopback
handoffs and Go pin `6f1263af4e13f70502187053004d4680d582e043`.
The [Go control](https://github.com/auenkr/temporal-rs/actions/runs/53258425033)
passed at `9f12ec4bc7284ac466bd027679ee6e33303ddbda`. The
[mixed baseline](https://github.com/auenkr/temporal-rs/actions/runs/53258422212)
at that commit stalled at 15/25 with wire and durable LOW at 3148567.
Rust expected an activity start at event 25, the timer command. That
failure masked the individual retry cases in the baseline. The
[changed mixed receiver](https://github.com/auenkr/temporal-rs/actions/runs/53258634354)
passed at `f71f45c639630e5754dd5163f28ebea050316d99` including all four
focused delayed_cancel_ tests.

Probes 11/73 completed the running workflow task with a timer and activity
command before flushing two starts and two completions. Check command links
and pending rows separately from the outstanding schedules eligible for
buffered results. Both lanes saw 35 events, four pending activities and two
pending timers. Probes 12/74 failed without a heartbeat. Probes 13/75 let
the first attempt time out and waited for Describe to show attempt two
with a start-to-close failure. Each retry variant yielded 27 events.

In pinned Go, respondactivitytaskfailed/api.go records completion before
RetryActivity reads its clock. timer_queue_active_task_executor.go calls
RetryActivity directly. On first-attempt timeout there is no completion
timestamp. Bound the decision time (scheduled retry minus policy delay)
between completion and workflow close for application failures, or between
original schedule plus start-to-close and close for this timeout. Require a
retry after close within the activity expiration, worker identity, cleared
start state and consistent heartbeat fields. A late receiver can see an
already elapsed deadline. Compare the entire pending protobuf to preserve it.

Both lanes saw 6/6, 12/12 and 18/18 with wire and durable LOW at the held
task (Go 3148575, Rust 3148571). At 57/57 the ceiling was 4194336, wire
4194336 Go and 4194329 Rust, durable 4194305 on both. Peak failed reads
were 13 and 8. Both reached 87/87 with durable next 4194391 then 4194395
after reconnect. Duplicate delivery preserved ownership, SQL row versions,
exact ordered histories and pending maps. No activity transfer, activity
timeout, retry timer or user timer was inserted for these closed probes.
The separate 11/5/5 retry chain passed replay, reuse and drain.

These cases cover standalone forced LOW delayed canceled roots. Timeout
support is limited to start-to-close on attempt one. Heartbeat timeouts,
later timeouts, mixed signal flushes, newly started command activities,
other command kinds and concurrent owners remain outside the comparison.

## Repeated activity timeouts, retry cutoff and unclaimed expiry

The two n64wavedlshapeworkp choices now include probes 14–16 behind gates
and 76–78 in the healthy tail. The [Go control](https://github.com/auenkr/temporal-rs/actions/runs/53261171469)
passed at `138c69ca8b0982944ec0c25fcf87b0d7772477d5` using pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. The [mixed baseline](https://github.com/auenkr/temporal-rs/actions/runs/53261174384)
at the same commit stopped at 15/25 with `invalid completed activity attempt`.
Both ACK samples stayed at 3148993. This first rejection masked the later
cases. The [changed mixed receiver](https://github.com/auenkr/temporal-rs/actions/runs/53261392996)
at `c262263f51800605429053ef5382fab42b1a3cdd` passed the sequential 2→4
sender-first comparison and all five focused delayed_cancel_ tests.

Observe a pending retry and its due time via Describe before polling the
next attempt on a private queue. Leave each claimed attempt unanswered.
The one-second start-to-close timeout produces three distinct outcomes.

- Exhaust three attempts. The final start carries the previous start-to-close
  failure. Its timeout has the same cause and MaximumAttemptsReached.
- On attempt two the ten-second next interval exceeds the eight-second
  total budget. Go emits ScheduleToClose with Timeout before the deadline.
  Both claimed cases had schedule/start/end 13/14/15 and 20 events.
- Leave the retry unclaimed after observing backoff. The four-second
  schedule-to-close deadline elapses. There is no final start, the timeout
  links to schedule 13 with start ID zero and the history has 19 events.
  Go checks the projected retry before scheduling it, so expiry here is
  while awaiting pickup after backoff. The preceding case covers refusal
  to enter a backoff that would extend past the deadline.

CancelReplay checks timeout cause, policy, timestamps, event references
and the next workflow task. Intermediate transient attempts are absent
from history. Import validates bounds and the final attempt, while the
source fixture observes individual retries. The one-second Describe
sampling interval can miss a short backoff under runner load.

Both lanes reached 6/6, 12/12 and 18/18 with wire and durable LOW at the
held task (Go 3148963, Rust 3148993). At 57/57 under ceiling 4194336,
Go wire/durable were 4194307/4194307 and Rust 4194329/3148994. Both saw
87/87 with durable next 4194391 before reconnect and 4194395 after.
Exact histories, empty pending maps, ownership and unchanged SQL versions
survived duplicate replay on both sides of reconnect. Insert triggers saw
no activity transfer, activity retry/timeout or user timer. The separate
11/5/5 chain passed duplicate, reuse and drain checks. Scope remains
forced delayed standalone canceled roots with a single activity in the
timeout batch. Parallel timeout results, heartbeat timeouts, mixed failure
causes and concurrent owners are outside this evidence.

## Parallel heartbeat and start-to-close expiry during delayed LOW import

From 9939759bc1364a74eb7ab240870f58f55ff270fa, fixture
b653b3e4cc4ecb845f43178859c2ab69ab647882 passed pinned Go in Actions
53264118115. Mixed sequential replacement passed in 53264597851 at
2266226688990b339c422bc9cdba836193b7598b, including six selected Rust
checks. Both used Go 6f1263af4e13f70502187053004d4680d582e043 and the
n64wavedlshapeworkp 2-to-4 isolated outage fixture.

Probes 17/79 kept a task scheduled. Their second starts and terminals
were 17/18, 20/21 and 22/23 in 27 events. In 18/80 a running workflow
task buffered all three results. Go flushed starts 23–25 before ends
26–28 in 33 events. The cause pairs were worker failure then heartbeat,
heartbeat twice and start-to-close twice. Retry pickup retained the first
heartbeat. The terminal failure carried the second payload while its
prior timeout omitted details. A queued sibling remained until closure.
Replay pairs by schedule and start ID, checks cause, policy, timing and
heartbeat evidence and preserves the pending task across batches.

At 6/6, 12/12 and 18/18 both wire and durable LOW stayed at the held
ID (Go 3149439, Rust 3149431). At 57/57 under 4194336, wire/durable were
4194315/4194315 and 4194329/3149432 respectively. Both reached 87/87
with durable next 4194391 before reconnect and 4194395 after. Exact
ordered histories, current ownership, empty terminal pending state and
unchanged SQL versions survived duplicate delivery on both sides. The
11/5/5 retry chain drained through reuse. Scope is standalone canceled
roots, two attempts, payload-bearing heartbeat expiry and bounded
schedule budgets. This does not establish arbitrary retry depth,
heartbeat expiry without details or simultaneous ownership.

The mixed control 53264121363 on b653b3e4cc4ecb845f43178859c2ab69ab647882
reached 6/6 and 12/12 but only 15/18, then timed out at 16/25 after
63 blocked reads. Wire and durable LOW both held at 3149465, so the
observed regression was stalled import without an unsafe ACK.

## Completed and failed roots after repeated heartbeat expiry

From 7161a4548864f287d035bfce097a6d3120e4a325, fixture
c51fb16d3e725731ffbd936fa6b532451fe12a63 passed pinned Go
6f1263af4e13f70502187053004d4680d582e043 in Actions 53280276880.
Unchanged mixed run 53280279583 stopped with `unsupported pending
activity snapshot`. Visibility stayed at zero through the 18-probe wave
while wire and durable LOW held safely at 3149926. The original pending
activity path expected all scheduled activities to remain outstanding.

Actions 53280526660 passed seven selected Rust checks and the same
isolated n64wavedlshapeworkp comparison at
f25ec36f5cb992eb6bb955aed0278575d4342a53. TerminalReplay validates
standalone delayed roots with both resolved and pending activities,
requires a parallel timeout, checks status and close links, and rejects
successors and failed closes missing their failure or carrying the wrong
retry state. The final attempt must exhaust its policy. Only the prior
failure survives as a cause, so replay bounds its delay using the actual
prior attempt number. The live source separately verifies the first
and second heartbeat payloads on pickup and the third on expiry.

Completed probes 19/81 had 26 events with starts and timeouts 17/18,
20/21 and 22/23. Failed probes 20/82 buffered starts 23–25 and results
26–28 in 32 events. Both preserved one queued sibling, no pending timer
or workflow task and no cancellation request. Before and after reconnect,
duplicates kept ordered history, current ownership, SQL versions and
pending maps unchanged. Insert triggers detected no activity transfers,
activity retries, timeouts or user timers for these closed executions.

At 6/6, 12/12 and 18/18, both ACKs held at Go 3149933 or Rust 3149945.
At 57/57 under 4194336, wire/durable were Go 4194336/4194316 and Rust
4194329/3149946. Both reached 87/87 with durable next 4194391 before
reconnect and 4194395 after. Evidence covers sequential owners, three
heartbeat attempts and a queued sibling. Fully drained roots, concurrent
owners and arbitrary retry depths are outside this comparison.

## Fully drained parallel roots with varied heartbeat retry depths

From 9b108d8241eb3ce3bb6fa43033ce40368098b33c the fixture at
befaf4da0bcacfb9f2b8aa7ae231c47b7dd943b2 passed pinned Go
6f1263af4e13f70502187053004d4680d582e043 in Actions 53283140567.
Mixed control 53283143799 rejected the close as `unsupported remote
snapshot close` and stalled at 0/18 with both ACKs held at 3150459.
With no pending rows the old selector skipped terminal replay. The
receiver now selects delayed replay using activity and fired timer
counts, then validates event links, ancestry, resolved schedules and
empty pending state. Actions 53283396931 passed at
1876f604da11dc924c7c7ffa45989d2b04df1129 including eight selected Rust
checks. The drained replay test rejects missing results, count mismatch
and residual pending work.

The n64wavedlshapeworkp fixture retains queued controls. Drained probes
21/83 closed successfully after four heartbeat attempts in 25 events.
Probes 22/84 failed after five attempts with transient starts 22–24
flushed ahead of results 25–27 in 31 events. Each retry received the
previous payload on its private queue. The heartbeat backoff was capped
at one second. Both had a worker failure followed by heartbeat expiry
and a start-to-close retry alongside the longer heartbeat sequence.
The source waited for zero activities before closing. Duplicate checks
before and after reconnect verified exact ordered histories, current
ownership, unchanged SQL versions, no buffered events, no outstanding
workflow task and empty activity and timer maps. Insert triggers saw no
activity transfer, retry, activity timeout or user timer for these runs.

At 6/6, 12/12 and 18/18 wire and durable LOW held at Go 3150501 or Rust
3150440. At 57/57 under 4194336, Go wire/durable were 4194336/4194313
and Rust 4194329/3150441. Both reached 87/87 at durable next 4194391
before reconnect and 4194395 after. This covers sequential ownership
and forced delayed standalone completed or failed roots with a fired
user timer. It does not establish timer-free parallel timeout recovery,
linked runs, arbitrary retry depths, payload-free heartbeat expiry or
concurrent owners. Raw history retains only the prior failure, so the
source fixture separately checks each transient attempt.

## Timer-free parallel timeouts and absent heartbeat details

Starting at 430cfe5808bbecc8dcf46663a45c6afa9d4d8253, the isolated
n64wavedlshapeworkp control at c331af5d4fc6d708591c633aae41a5ec22fbd153
passed pinned Go 6f1263af4e13f70502187053004d4680d582e043 in Actions
53285664036. The unchanged Rust receiver in 53285666892 rejected the
snapshot shape or ownership and stayed at 0/18 with both ACKs at the
held task 3150829. The same eval tree passed in mixed run 53285729958
at c2b6d14ed673554168d96a8ac5c4a6f09ffae1d4, including nine selected
Rust tests.

Probes 23/85 scheduled three activities on the first task without a
user timer. No heartbeat RPC was sent. The heartbeat activity exhausted
on attempt one with no prior cause, the mixed activity exhausted on
attempt two after a worker failure and the deadline activity exhausted
on its second start-to-close timeout. Completion took 17 events. In
24/86 a forced task preceded scheduling. A sibling succeeded on its
second attempt after heartbeat expiry, and a running task buffered the
remaining results. Heartbeat RPCs omitted details. The heartbeat activity
exhausted on attempt three and the workflow failed in 26 events.

A drained parallel root needs multiple scheduled activities but no
particular event count, user timer or fixed retry depth. For timer-free
completions that overlap ordinary activity replay, inspect all validated
raw pages for a timeout before selecting the validator. Keep ordinary
completion checks otherwise. Successful sibling retries use policy bounds
and the prior retryable failure type. Exhaustion requires a positive
attempt equal to the policy maximum, no prior failure on attempt one,
and matching prior failure and cause on later attempts. A heartbeat
timeout requires a configured interval and valid deadlines. The details
field may be absent. Raw events alone cannot distinguish no heartbeat
from a heartbeat without details or reconstruct every transient attempt.

Go and Rust reached 6/6, 12/12 and 18/18 with wire and durable LOW held
at 3150869 and 3150829 respectively. At 57/57 under 4194336 their
wire/durable pairs were 4194309/4194309 and 4194329/4194305. Both
recovered 87/87 at durable next 4194391 before reconnect and 4194395
after. Both duplicate passes preserved ordered histories, SQL versions,
current ownership, empty activity and timer maps, zero user timer count
and no buffered events or pending workflow task for the new probes.
No activity transfer, retry, timeout or user timer dispatch was observed.
Scope remains forced delayed standalone roots with sequential owners.
The live fixture covers depths one through five across its controls.
It does not establish linked runs, concurrent ownership, arbitrary
failure chains or explicitly present empty payload lists.

## Delayed LOW continue-as-new after an activity retry (2027-01-02)

Base `0aefe340c7895180da85f7cfb477b97d87014c19`, pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. In the n64wavedlshapeworkp
2-to-4 sequential swap, probes 25 and 26 share a workflow and private
queue. Fail activity attempt one, complete attempt two, then pass its
binary result as continue-as-new input. Close the successor on its first
task. Generate forced LOW for the predecessor first, withholding ordinary
HIGH. Both runs share the first outage gate. Go 53288434547 and Rust
53288732635 reached 25/25 with 62 blocked reads. The same workflow can
serialize behind its first read. Count every gated workflow head, require
both run IDs absent while blocked and a final source page for each run.

On `b0de920b7f9d009acf7b56e1e66b8f459dfca9e8` Go 53290351030 passed
and unchanged Rust 53290354074 rejected snapshot shape or ownership and
stalled healthy progress. On `23256744207a7a27521d5c9b9000e29cf16db73e`
Rust 53290376841 reached 57/57 but the SQL audit caught an activity
transfer for predecessor schedule 5. Use closed snapshot replay for this
predecessor to validate empty maps without dispatching the schedule.
Keep the predecessor non-current. Require a durable matching predecessor
before publishing the successor. Check the terminal task, forward and
reverse links, first and original IDs, workflow initiator, attempts,
version, type, queue and input. Missing predecessors remain retryable.

Rust `596d22919dbdea09266614b1ff740e910aa36844` passed 53293517941
including 10 selected tests. At 57/57 with ceiling 4194336 Go wire/durable
was 4194336/4194310 and Rust was 4194329/4194329. Both reached 87/87
with durable next 4194391 then 4194395 after reconnect. Duplicate LOW
replay on each side of reconnect preserved SQL row versions, ordered
11-event predecessor and 5-event current successor histories, exact
links, drained activity and timer maps, no pending workflow task and no
buffered events. No activity transfer, activity retry, timeout or user
timer dispatch was observed for the pair. This covers direct two-run
workflow continuation with one retried activity, sequential owners and
predecessor-first delivery. It does not establish successor-first
recovery, longer continuation chains, cron or overlapping owners.

## Integrating both orders of delayed activity continuation (2027-01-02)

Use the cumulative branch `t3/low-linked-tail-first` from
`0aefe340c7895180da85f7cfb477b97d87014c19`. The predecessor-first slice
ends at `c96f55d47934e3f615e43a006f900a5ebf2e147a` and is required by the
successor-first changes. If that slice is already integrated, apply only
the range after it. Keep the Rust remote snapshot checks and suppression
of stale activity dispatch together with both evaluation pairs, their
relay gates, SQL checks and this evidence. Control and CI refs are not
additional integration commits. The predecessor-first controls above
are Go 53290351030 and patched Rust 53293517941. The new comparison also
runs those probes (25, 26) alongside the opposite order (32, 33).

On control `6ee524af6719a0f9840a7981589aae1e9b7d7d63`, pinned Go
53309002695 reached 57/57 with wire and durable LOW at the withheld
predecessor task 4194336. The successor was already current and both
predecessor SQL counts were zero. Its current row retained xmin and ctid
through import, duplicate replay and reconnect. Rust 53309005896 stopped
at 56/57, wire and durable LOW 4194335, repeatedly reporting `missing
delayed continuation root`. Waiting for local predecessor state blocks
its own later task on a serialized workflow. Hold the bounded predecessor
import separately from ancestry reads. Only a bounded final page counts
as delivery. Reuse the versioned raw predecessor reader and activity
replay validator to prove the link without writing the missing run.
When its task arrives, verify the completed current successor, its start
and the close link before inserting the predecessor without ownership.

Patched Rust `a4d989f9f1592a7c4e11ededce4b66bb18ca0154` passed
53309013170 including 11 selected tests. At 57/57 wire LOW was 4194329
and durable LOW 4194321, both below 4194336. The early owner row stayed
`12152|(4,8)` across late insertion and both duplicate checks. Go and
Rust reached 87/87 at durable next 4194391 then 4194395 after reconnect.
Both orders preserved exact 11-event non-current and 5-event current
histories, run links, empty pending activity and timer maps, no buffered
events or pending workflow task, and no stale activity or user timer
dispatch. Rerun `history-raw-terminal.yml` with `unequal_readiness`
`low-bootstrap-completed-activity-retry-exhausted-propagate-chain-tail-first-three-outage-swap-rust-cross-rust-source-both-sender-first-progress-m3-n64wavedlshapeworkp-2to4`
and the corresponding `go-go-source` control after integration.
Scope is two direct runs after one successful activity retry with
sequential owners. The predecessor snapshot is delayed while remote
ancestry is readable. This does not establish longer continuation chains,
concurrent owners, missing source history or general cron recovery.
