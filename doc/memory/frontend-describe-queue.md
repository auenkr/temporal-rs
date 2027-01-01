# DescribeTaskQueue enum compatibility

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` compares the numeric
`ApiMode` and `TaskQueueType` directly in `service/frontend/workflow_handler.go`.
The Rust Frontend used generated prost accessors that substitute the default
variant when a client supplies an unknown number. A nonzero unknown mode
therefore admitted partition names through legacy validation. A future
queue type could also be rewritten to Workflow before reaching Matching.

Compare the raw fields in `workflow_handler/task_queues.rs`. Only mode zero
allows partition names. Enhanced mode always routes the description through
Workflow. In other modes only a zero queue type defaults to Workflow.
Preserve nonzero unknown values on normal queues for the peer to interpret.

Use `EVALS_DESCRIBE_QUEUE=true` with the isolated mixed held-update fixture.
`workflow_describe_queue.go` issues identical public requests against both
Frontend listeners sharing Go Matching. The queue is empty and generated
per run to allow full protobuf equality on successful legacy status reads.
Compare exact InvalidArgument messages on reserved partition names. The
Rust handler test captures unknown type 99 at the Matching boundary.

[Focused Actions run 53059942210](https://github.com/auenkr/temporal-rs/actions/runs/53059942210)
passed candidate `0cffef67f` with driver `0a7b040c3`. Restoring the old
getter comparisons on the runner made the regression test fail as expected.
After restoring the candidate all seven task queue handler tests passed.
Eight paired gRPC checks agreed. Mode zero accepted the partition. Modes
1, 99 and -1 rejected it. The four root checks returned equal status-bearing
responses for default and activity types in modes 0, 99 and -1.

Scope is enum handling at the Frontend boundary. Unknown queue types were
checked with a recording Matching client only. Live Rust Matching and
pre-1.24 Matching responses using reserved legacy fields were outside this
run. The existing legacy response limitation remains in `protobuf.md`.

## Live Matching replacement

[Run 53061348198](https://github.com/auenkr/temporal-rs/actions/runs/53061348198)
reproduced a second gap on `c70195139`. Both Frontends returned legacy
status for type 99 on Go Matching. Both received InvalidArgument `invalid task type` on Rust Matching. Engine construction rejected the number just
for typed dynamic configuration. `862ee95c5` uses QueueConfig's existing
Unspecified fallback for initial settings and subscriptions. The partition
and backlog database key still carry the raw number. This affects shared
manager construction. The fixture covers descriptions of empty queues only,
without testing dispatch or overrides specific to a future type.

[Run 53062116406](https://github.com/auenkr/temporal-rs/actions/runs/53062116406)
saw a transient Go Frontend connection refusal after the replacement.
SwapMatching verifies the executable, but Frontend connections may still be
recovering. Probe each listener on a separate fresh queue for up to 30 seconds,
retrying only Unavailable. Keep measured requests single-shot.

[Run 53063358262](https://github.com/auenkr/temporal-rs/actions/runs/53063358262)
passed `fae9a9fa4` with isolated driver `9cb821e11` on
`wip/jan01-check-describe-matching` using persistence.yml live_business_ids.
Three Matching and seven Frontend tests passed. Both live Frontends stayed
up across Go to Rust Matching replacement on disposable PostgreSQL. Each
owner used a fresh root for 12 paired cases, 48 public calls overall.
Successful protobufs matched across all four combinations, including legacy
status and enhanced unversioned workflow and activity stats. Reserved
partition errors matched exactly. Runner-only handler traces on each peer
showed two calls each for (mode, type) (0, 99), (99, 99), (-1, 2) and four
for (1, 1), including enhanced input type 99 forced to Workflow. No trace
code ships in either service. Pre-1.24 responses remain outside this test.

## Populated private queues

[Focused run 53064789606](https://github.com/auenkr/temporal-rs/actions/runs/53064789606)
passed candidate `80a529620` with driver `3724d83f1` on
`wip/jan01-check-populated-queue`. Enable `EVALS_POPULATED_QUEUE=true`
inside the mixed DescribeTaskQueue fixture with `config/describe-populated.yaml`.
This fixture uses one read and write partition so the legacy root status hint
and aggregate count observe the same backlog. Production defaults are unchanged.

Pinned Go History supplied real tasks in an isolated namespace. Each Matching
owner got a fresh UUID queue and run. Rust Frontend polled workflow tasks and
Go Frontend polled the activity. Both listeners read both types. Check the run
on pickup, first activity attempt and ID, and advancing workflow started event.
The workflow backlog went 1 → 0 → 1 → 0 across scheduling and completion of
the activity. Activity backlog went 1 → 0 after pickup, before completion.
Each type initially had no poller and then exactly its own recent identity.
Both implementations matched these expectations in all 48 populated checks
(six phases × two modes × two Frontends × two Matching owners), in addition
to the 24 paired empty-queue cases. No service change was needed.

Allow 30 seconds per phase shared by both listeners and modes, sampling every
500 ms because the default describe cache can retain a previous result for
five seconds. Require legacy status hint and approximate count, and enhanced
unversioned per-type count, along with exact poller identity. This tests
convergence only. Rates, ages, poller expiry, multiple partitions, populated
queue takeover and simultaneous workers remain outside this fixture.

## Two populated partitions

[Run 53066622133](https://github.com/auenkr/temporal-rs/actions/runs/53066622133)
passed `bddf28fe1` using driver `16e8f2924` on `wip/jan01-check-multipart-queue`.
Use `EVALS_MULTIPART_QUEUE=true` with `EVALS_DESCRIBE_QUEUE=true` in the mixed
fixture and `config/describe-multipart.yaml` for two read and write partitions.
The fixture leaves cache timing and production defaults unchanged.

Each Matching owner ran 24 workflows on a fresh private queue. Both public
Frontends alternated polls. Each delivery had to be a first attempt for a
pending workflow ID and run ID. Schedule one activity per workflow, hold all
activity completions until the activity backlog drains, then release them and
complete the resulting workflow tasks. At each checkpoint both Frontends have
30 seconds together to converge, sampling every 500 ms. Request ReportStats
on the root only. Add the root and /_sys/<name>/1 status hints and require
both legacy root stats and enhanced unversioned stats to equal this sum and
the independently tracked pending count. Compare local identities by partition
across Frontends. Enhanced pollers must equal the union without duplicates
and match the expected identities for the type.

Observed root/child hints at full and half backlog follow. Each row ended
at 0/0. Random load balancing can change the split. Require both partitions
to hold work at full backlog and allow any nonnegative split at half drain.

| Matching | Batch | Full | Half |
| --- | --- | --- | --- |
| Go | Initial workflow | 15/9 | 11/1 |
| Go | Activity | 11/13 | 6/6 |
| Go | Final workflow | 10/14 | 4/8 |
| Rust | Initial workflow | 10/14 | 4/8 |
| Rust | Activity | 12/12 | 7/5 |
| Rust | Final workflow | 13/11 | 7/5 |

All 18 paired snapshots agreed. The run also passed 24 empty-queue pairs
and ten focused unit tests. No service divergence was observed. This covers
one Matching host at a time and Go History. It does not measure expiry,
exact rates or ages, simultaneous poll requests, or a takeover mid-drain.

## Graceful replacement at half drain

[Focused run 53067807776](https://github.com/auenkr/temporal-rs/actions/runs/53067807776)
passed candidate `bb9634ef6` with driver `2352d4a09` on
`wip/jan01-check-mid-drain`. Set `EVALS_MID_DRAIN=true` in the mixed
DescribeTaskQueue fixture with `config/describe-multipart.yaml`. Three fresh
private queues each hosted 24 runs. Go History and both Frontends remained
live. Stop Matching gracefully before starting the next process on the same
PostgreSQL store. SwapMatching checks the new PID and executable. Probe each
Frontend on an unrelated queue before reading the measured queue.

All nine handoffs retained the following root/child hints on both listeners.
These are observations, not required random splits.

| Batch | Go → Go | Go → Rust | Rust → Go |
| --- | --- | --- | --- |
| Initial workflow | 9/3 | 8/4 | 7/5 |
| Activity | 7/5 | 7/5 | 5/7 |
| Final workflow | 7/5 | 9/3 | 5/7 |

Each batch yielded five paired snapshots with 30 seconds per snapshot for
convergence. Legacy root stats and enhanced stats agreed with the sum of
partition hints at 24, 12 before shutdown, 12 after restart, 10 after two
new polls, and zero. Require the same partition split across the restart.
Poller history cleared on replacement even in the Go control. After one poll
through each Frontend only the two fresh identities appeared in the union
and enhanced view. Both remained visible at full drain.

The 45 paired snapshots and ten focused unit tests passed. The 216 public
task deliveries covered each pending workflow/run pair once per phase with
first attempts, advancing workflow start events and the expected activity
ID. Activity tokens acquired before replacement also completed afterward.
No service changes were needed. This checks observed delivery under graceful
sequential ownership. It does not establish exactly-once execution under
crashes, overlapping owners, or lost completion replies.

## Rust History and final event checks

[Run 53072377892](https://github.com/auenkr/temporal-rs/actions/runs/53072377892)
passed `a2b13968e` with driver `2216e022d` on `wip/jan01-check-history-drain`.
The two isolated mid-drain jobs selected pinned Go and Rust History through
CHASM_RUST_HISTORY. Both rechecked History and Frontend processes at exit.
Each included Go → Go, Go → Rust, Rust → Rust and Rust → Go for initial
workflow, activity and final workflow tasks. Each of 24 sequential handoffs
kept the same per-partition counts across shutdown. Poller history cleared,
then reflected only the fresh identities. Both listeners agreed on all 120
paired snapshots. Each of 192 runs delivered three first-attempt tasks, 576
in total. Both Frontends returned equal history protobufs for each run.
Check all 11 event types and consecutive IDs, the two workflow task chains,
the probe activity and its links, and the close link to event 10. Separate
History jobs use the same assertions on independent runs.

A stationary partial backlog need not match the number of pending runs.
[Run 53069369763](https://github.com/auenkr/temporal-rs/actions/runs/53069369763)
saw 14 for 12 pending with Rust History and Rust Matching. Pacing polls by
100 ms still yielded 11 for 10 pending with Rust History and Go Matching in
[run 53071122397](https://github.com/auenkr/temporal-rs/actions/runs/53071122397).
Go priTaskReader.ackTaskLocked and Rust FifoReader::ack_in_memory advance
through a contiguous acknowledged prefix. This can explain an overestimate,
but the logs did not establish the cause. No runtime change was justified.

Removed pacing. After six seconds of observation, if both listeners agree
on the partition hints, both aggregates equal their sum, identities match,
and the sum is above pending but below the original total, allow one more
verified delivery and remeasure. Allow at most three such advances at each
partial checkpoint. Keep a 30-second limit per sample loop. Require exact
counts at every accepted snapshot, with no advance between before and after
restart or at full drain. Only one checkpoint moved in the passing matrix.
With Rust History and Go → Go, hints 9/5 for 12 pending became 9/2 for 11
after another delivery. Both sides retained 9/2 across replacement. The
other 23 swaps occurred with 12 pending. The test does not guarantee exact
approximate counts at every paused position or under crash recovery.

## Fixed partial backlog without another delivery

[Ordinary routing run 53074091801](https://github.com/auenkr/temporal-rs/actions/runs/53074091801)
used candidate `0131814af` and driver `46dbbb862` on
`wip/jan01-check-fixed-drain`. Enable EVALS_FIXED_DRAIN and
EVALS_MULTIPART_QUEUE inside the mixed description fixture. The two isolated
History jobs each ran Go Matching then Rust Matching on separate private
queues. Before polling a batch, read the PostgreSQL tasks table and decode
AllocatedTaskInfo in task ID order for scheduled events 2, 5 or 8. Require
one row per expected workflow/run and actual work on both partitions.
The snapshot survives later garbage collection. Subtract observed deliveries
by workflow and run to obtain the pending count per partition. Independently
count from the earliest pending ID to the end of each partition, including
later delivered tasks. This predicts the backlog under contiguous FIFO ack.

At 18, 12 and 6 pending, stop polling and completing tasks. Sample both
Frontends once per second for 12 seconds with a 20-second RPC budget.
Require three consecutive agreeing samples at the end, including poller
identities. Each of the 36 holds matched actual pending work at the end.
Across 468 paired samples, the first simultaneous exact legacy and enhanced
aggregate readings occurred at 1.017–5.059 seconds with Go Matching and
1.032–5.096 seconds with Rust Matching. This is sampled timing under the
five-second cache TTL. The retained task order showed no gap at these cuts.

[Controlled routing run 53075918486](https://github.com/auenkr/temporal-rs/actions/runs/53075918486)
used `b4cf2367d`, driver `170c66d2d`, Go History and EVALS_CHILD_FIRST.
Only the runner's Go client load balancer directed its first read per
held-child queue name and type to partition 1. Subsequent reads used normal
routing. Neither Matching implementation was modified. Hold after one
public delivery in each batch, with 23 runs still pending. Both Frontends
reported these root/child hints and both aggregate modes agreed with the sum.

| Matching | Batch | Pending | Observed after 12 s | Aggregate |
| --- | --- | --- | --- | --- |
| Go | Initial workflow | 8/15 | 8/16 | 24 |
| Go | Activity | 5/18 | 5/18 | 23 |
| Go | Final workflow | 11/12 | 11/13 | 24 |
| Rust | Initial workflow | 14/9 | 14/10 | 24 |
| Rust | Activity | 12/11 | 12/12 | 24 |
| Rust | Final workflow | 12/11 | 12/11 | 23 |

All four overestimates matched the stored FIFO suffix exactly. Each included
one delivered child task behind an earlier pending task. This agrees with
Go priTaskReader.ackTaskLocked and Rust FifoReader::ack_in_memory. Waiting
through two cache lifetimes alone did not correct those hints. The routing
hook does not force delivery order. The test reports which order occurred.
This explains a mechanism consistent with the earlier observations without
proving their precise cause. Across both runs all 432 task deliveries and
144 final histories passed the original exact checks. No runtime change was
indicated. These measurements cover private PostgreSQL FIFO queues and a
bounded pause, without a restart during the hold or a claim of permanent lag.

## Controlled FIFO gap across graceful replacement

[Run 53078568853](https://github.com/auenkr/temporal-rs/actions/runs/53078568853)
passed `189dd4859` with driver `f53a408e7` on `wip/jan01-check-gap-restart`.
Use EVALS_GAP_RESTART in the mixed description fixture with the two-partition
config. The runner-only Go client overlay limits routing changes to fresh
`gap-restart-` queues. Go History writes both workflows to child 1. Go
Frontend polls the child once, then the root. Both Frontends read counts
and histories. Neither Matching service has instrumentation. Each process
exits before its replacement starts.

The two stored task IDs were 1 and 2 with distinct runs. Require task 2
first, leaving task 1 pending, and keep the original token through takeover.
Go → Go, Go → Rust, Rust → Rust and Rust → Go all produced the following
PostgreSQL snapshots. Queue and subqueue zero ack levels matched throughout.

| Stage | Lease | Durable ack | Stored count | Task rows | Both Frontends, legacy and enhanced |
| --- | --- | --- | --- | --- | --- |
| After task 2, before stop | 1 | 0 | 0 | 2 | 2 |
| After replacement loads child | 2 | 0 | 2 | 2 | 2 |
| Immediately after task 1 | 2 | 0 | 2 | 2 | Unsampled |
| After duplicate probe and public drain | 2 | 0 | 2 | 0 | 0 |
| Receiver stopped, before reacquisition | 2 | 100000 | 0 | 0 | Offline |

Root/child hints were 0/2 before and after replacement and 0/0 after drain.
Only the child poller appeared before shutdown. The replacement initially
had none and the final view showed only the root poller. An eight-second
root poll while both tokens were live returned no duplicate. Both workflows
completed using the original tokens through opposite Frontends. All eight
runs had first-attempt deliveries and matching five-event histories through
both listeners with exactly one task start, task completion and workflow close.

[Run 53077492749](https://github.com/auenkr/temporal-rs/actions/runs/53077492749)
ended at public drain. The follow-up added an explicit stopped-process read
because deletion and public convergence can precede the durable metadata
flush. Require the flushed watermark to cover both IDs and both stored
counts to be zero. The exact range boundary and GC timing are observations.
This exercise covers controlled workflow routing, Go History and graceful
sequential owners, without crash recovery or an unbounded duplicate watch.

## Fresh work after the gap receiver flushes

[Focused run 53079754635](https://github.com/auenkr/temporal-rs/actions/runs/53079754635)
passed `72bc8e46e` with driver `1c1304b86` on `wip/jan01-check-gap-fresh`.
Use EVALS_GAP_RESTART as above. The Actions-only overlay now also directs
Rust History writes on private `gap-restart-` queues to child 1. Separate
Go and Rust History jobs each ran Go → Go → Go, Go → Rust → Go,
Rust → Rust → Rust and Rust → Go → Rust. Every handoff followed a clean
exit. The returning owner is a new process using the original implementation.

All eight cases delivered ID 2 before ID 1 and kept the original token valid.
After closing both workflows the receiver stopped and flushed lease 2. Read
the metadata before restarting. Reopen the same queue, check both Frontends,
probe for stale work, then submit a third distinct workflow to the same child.
The probe uses a 17-second deadline to allow the reader to age past the
ordinary deletion interval. The fresh task must be the only stored row,
match its run and scheduled event 2, and exceed the persisted watermark.

| Stage | Lease | Child ack | Stored count | Rows | Public backlog |
| --- | --- | --- | --- | --- | --- |
| First flush | 2 | 100000 | 0 | 0 | Offline |
| Reopened | 3 | 100000 | 0 | 0 | 0 |
| Fresh ID 200001 | 3 | 100000 | 0 | 1 | 1 |
| Fresh drain | 3 | Unsampled | Unsampled | Unsampled | 0 |
| Final flush | 3 | 200001 | 0 | 0 | Offline |

Both listeners agreed on partition hints and legacy and enhanced aggregates.
The persisted count lagged the fresh insertion on both implementations.
Check the final ack covers the fresh ID and both metadata counts and row
count are zero. Literal ID values are observations with the default range
size. All 24 workflows returned attempt one with started event 3 and equal
five-event histories through both Frontends. Recheck the original histories
after completing the fresh work. No stale token or execution appeared in
the bounded probes, including the eight-second poll after fresh completion.
This covers controlled routing and graceful replacement only. No runtime
or default configuration change was indicated.

## Activity FIFO gap, graceful handoff and fresh work

[Run 53082539129](https://github.com/auenkr/temporal-rs/actions/runs/53082539129)
passed candidate `7ec24149b` with driver `20e6ed322` on
`wip/jan01-check-activity-gap`. Add EVALS_ACTIVITY_GAP=true to the gap
restart fixture. Both pinned Go and Rust History jobs ran all four Matching
pairings, returning to the original implementation after the first drain.
Each of three workflows per case had its own normally routed workflow queue.
Only the shared synthetic activity queue used the runner's child routing.
Select the PostgreSQL child key with queue type byte 2 and check the stored
allocation ID, workflow ID, run ID and scheduled event 5 before delivery.

All eight cases produced the same observations. IDs 1 and 2 occupied child 1.
ID 2 arrived first. Its token stayed live across replacement. Both Frontends
reported 0/2 root/child hints and 2 in legacy and enhanced aggregates before
and after replacement. The local identity disappeared on restart. After the
blocking pickup and duplicate probe the public count reached zero, with only
the root identity. Both tokens completed successfully. Each fresh write was
ID 200001 and brought the public count from zero to one, then back to zero.

| Stage | Lease | Durable ack | Stored count | Activity rows |
| --- | --- | --- | --- | --- |
| Gap before stop | 1 | 0 | 0 | 2 |
| Reload and blocking pickup | 2 | 0 | 2 | 2 |
| Public drain | 2 | 0 | 2 | 0 |
| Graceful flush | 2 | 100000 | 0 | 0 |
| Reopen | 3 | 100000 | 0 | 0 |
| Fresh write | 3 | 100000 | 0 | 1 |
| Final flush | 3 | 200001 | 0 | 0 |

All 64 paired queue snapshots agreed. All 24 activities and 48 workflow
tasks arrived on attempt one. Both listeners returned identical 11-event
histories per run with contiguous IDs and correct scheduling, start,
completion and close links. Original histories were rechecked after the fresh
activity. No stale delivery appeared during the 8, 17 and 8 second deadline
probes. This covers controlled placement and sequential graceful ownership.
It makes no claim about sticky queues, crashes or unlimited observation.
No service or production default changes were needed.

### Schedule-to-start expiry in the activity FIFO gap

[Focused Actions 53084110198](https://github.com/auenkr/temporal-rs/actions/runs/53084110198) passed candidate `c225fb43a` using runner driver `150bf63bc` and pinned Go `6f1263af4`. Set `EVALS_ACTIVITY_GAP_EXPIRY=true` alongside `EVALS_GAP_RESTART=true` and `EVALS_ACTIVITY_GAP=true` with the driver's private partition routing. The suite budget increases to 12 minutes for expiry. Go and Rust History each passed Go→Go, Go→Rust, Rust→Rust and Rust→Go Matching with both public Frontends. The synthetic child received IDs 1 and 2. The worker claimed 2 and held its token across graceful shutdown. Only ID 1 had a 30 second schedule-to-start deadline.

Both Frontends returned equal protobuf histories at five events after shutdown and seven before replacement. Event 6 was ActivityTaskTimedOut linked to schedule 5 with started ID 0 and ScheduleToStart failure. Observed elapsed times were 30.0017–30.0030 seconds and retry state was Timeout. Event 7 scheduled the final workflow task. Start 8, completion 9 and workflow completion 10 closed the exact sequence. The neighbor and fresh run each had the ordinary 11 events on attempt one. Both listeners returned matching histories again after fresh work.

All eight expired checkpoints retained two rows with ack 0 and stored count 2. All 16 initial Frontend snapshots showed root/child hints 0/2, legacy and enhanced totals 2 and no pollers. These initial counts are observations during reload. The eval requires convergence to zero on both listeners after the empty root poll, which returned neither the expired activity nor a duplicate neighbor. At that point rows were gone while persisted ack/count remained 0/2. Graceful flush advanced ack to 100000 with zero count and rows. Reopen stayed empty, fresh ID 200001 was the only row and the final flush reached ack 200001 with zero rows and count. Queue estimates can include expired work until Matching processes the backlog.

This covers sequential graceful owners and bounded polls on disposable PostgreSQL queues. It does not establish behavior for crashes, overlapping owners or random partition selection. No service or default change was needed.

### Workflow cancellation of the unstarted FIFO head

[Focused Actions 53085831972](https://github.com/auenkr/temporal-rs/actions/runs/53085831972) passed candidate `74545324d` with driver `ff7058e27` and pinned Go `6f1263af4`. Enable `EVALS_ACTIVITY_GAP_CANCEL=true` with the private activity gap routing and `EVALS_GAP_RESTART=true`, `EVALS_ACTIVITY_GAP=true`. Leave expiry off. Go and Rust History each passed Go→Go, Go→Rust, Rust→Rust and Rust→Go Matching with sequential graceful owners on disposable PostgreSQL queues.

With child task 2 claimed and its token held, Rust Frontend signaled the head workflow. Go Frontend returned workflow task 8 and Rust Frontend accepted its sole command requesting cancellation of activity schedule 5. Both listeners returned equal 12-event histories before shutdown. Request 10 linked to workflow task completion 9 and schedule 5. Cancellation 11 linked to request 10 and schedule 5 with started ID zero, identity `gap-cancel` and the pinned Go `ACTIVITY_ID_NOT_STARTED` payload. The workflow stayed open with task 12 scheduled while the replacement drained the stale rows. No poll returned the canceled task or a duplicate neighbor. Both listeners agreed on the final 15 events through completion 15, including after fresh work. The neighbor and fresh activity each completed on attempt one with 11 workflow history events.

All eight cases showed public backlog 2 after cancellation despite stored count 0, ack 0 and two rows. After replacement both listeners still reported root/child 0/2 and legacy/enhanced 2 with no pollers. After the empty poll both reached zero and rows were gone while persisted count was 2 and ack 0. Graceful flush advanced ack to 100000 with zero count and rows. Reopening accepted fresh ID 200001 alone and final flush reached ack 200001, count 0 and zero rows. These observations cover bounded polls and controlled partition routing. No runtime or default changes were needed.

### Cancellation of the claimed activity across graceful handoff

[Focused Actions 53087705159](https://github.com/auenkr/temporal-rs/actions/runs/53087705159) passed candidate `d0636a093` with driver `6e7684094` against pinned Go `6f1263af4`. Enable `EVALS_ACTIVITY_GAP_STARTED_CANCEL=true` with `EVALS_ACTIVITY_GAP=true` and `EVALS_GAP_RESTART=true` using the private routing fixture. Leave expiry and unstarted cancellation off. Go and Rust History each passed Go→Go, Go→Rust, Rust→Rust and Rust→Go Matching with sequential graceful owners.

The worker claimed child task 2 while task 1 remained queued. Heartbeats through both Frontends on the original token reported cancellation false initially, then true after the workflow command and again after replacement. Neither pause nor reset was reported. Both listeners agreed on the 10-event prefix ending in cancellation request 10 linked to schedule 5 and workflow task completion 9. The live worker start was transient. After the neighbor drained and the empty poll found no duplicate, Rust Frontend accepted the original token with `gap-stopped` details and Go Frontend rejected replay with `NotFound`. Both listeners agreed on all 16 events, including the materialized attempt-one start 11 and cancellation 12 linked to schedule 5, start 11 and request 10. Workflow completion 16 linked to task completion 15, which referenced start 14. The neighbor and fresh run each had 11 events and one successful attempt. All three histories were checked again after fresh delivery.

In all eight cases public backlog stayed 2 through cancellation request and reload. Two rows remained with ack 0 and persisted count 0 before shutdown, then count 2 after reload. After the empty poll both public totals and row count were zero while persisted ack/count remained 0/2. Graceful flush advanced ack to 100000 with zero count. Reopen delivered only fresh task 200001 and final flush showed ack 200001, count 0 and no rows. Evidence is limited to bounded polls on synthetic queues with controlled routing. No runtime or default changes were needed.

### Pending worker cancellation across History handoff with stable Matching

[Focused Actions 53092758076](https://github.com/auenkr/temporal-rs/actions/runs/53092758076) passed `2bd3fa5f4` using driver `142bdb270` and pinned Go `6f1263af4`. Add `EVALS_GAP_HISTORY=true` and `EVALS_FIXED_MATCHING=go` or `rust` to the started cancellation fixture. The initial History implementation selects the completing Frontend for the whole job. Each job cycles initial→initial→peer→peer→initial on fresh synthetic queues. Four jobs cover every History pairing under each fixed Matching implementation with both completion/replay directions. The driver checks four successful handoffs per job. Only this mode gets an 18-minute suite budget.

Each replacement waited for graceful exit and removal from both Frontend rings before starting the next History executable. Only the History PID changed. Matching kept the same PID and lease 1. Both Frontends saw the original task 2 token report cancellation false before request, true before shutdown and true after replacement. Both returned matching 10-event pending histories on each side. Completion succeeded once and replay through the opposite Frontend returned NotFound. The final 16-event sequence linked request 10 to schedule 5 and workflow task completion 9, transient start 11 to schedule 5, and cancellation 12 to 5, 11 and 10 with worker details intact. The neighbor and fresh activity each completed on attempt one. Bounded empty polls found no duplicate delivery. Both listeners agreed again on all histories after fresh work.

[First probe](https://github.com/auenkr/temporal-rs/actions/runs/53089308585) incorrectly assumed exactly two physical entries after takeover. [Second probe](https://github.com/auenkr/temporal-rs/actions/runs/53090857104) decoded repeated transfers for the original workflows and showed that acknowledged rows can remain until the next deletion batch. The final fixture reconciles each sampled row by task ID, workflow, run and scheduled event with both public backlog views. It requires one outstanding fresh row above durable ack and eventual zero physical rows without restarting Matching. Six cases ended at ack 3, six at 4 and four at 5, all with zero count and rows. Replay counts varied even for the same History pairing. Do not infer duplicate worker delivery or an implementation difference from those counts. This covers sequential graceful handoffs and controlled routing only. No production changes were needed.

### Sequential replacement of both services during pending cancellation

[Focused Actions 53095061805](https://github.com/auenkr/temporal-rs/actions/runs/53095061805) passed `f6ab4321b` with driver `f48d657e6` against pinned Go `6f1263af4`. Add `EVALS_GAP_BOTH=true` to the History handoff fixture. In this mode `EVALS_FIXED_MATCHING` selects the initial Matching implementation. Each of the four initial History/Matching combinations ran four fresh queues. The jobs replaced both services in their original languages, switched both to their peers, replaced both in place again, then switched both back. History went first on steps one and four and Matching first on steps two and three. This gives eight of each order, including same-language controls and mixed directions. Each job used its initial History language for cancellation completion and the opposite Frontend for replay. Completion direction was not independently crossed with every order and pairing.

Each old process exited gracefully before its successor started. The fixture checked the executable and required only the selected PID to change at each step. Both Frontends saw cancellation false before the command, then true on the same token before, between and after swaps. All three pending checks agreed on the 10-event history through request 10. Completion succeeded, replay returned NotFound and the 16-event sequence linked start 11 to schedule 5 and cancellation 12 to schedule 5, start 11 and request 10. The neighbor and fresh run each completed on attempt one with 11 events. Both listeners agreed again after fresh work. No duplicate was delivered in the bounded polls.

Both public backlog views reconciled to the decoded rows. Three cases had one copy per activity, seven had an extra queued neighbor and six had an extra copy of each. All 16 advanced from Matching lease 1 to 2, then drained without another replacement. Final top-level and subqueue counts and physical row counts were zero. Ack covered fresh ID 100001 in ten cases, 100002 in four and 100003 in two. Physical copy counts alone do not predict fresh IDs because transfers can precede or follow the lease change. This evidence covers only controlled synthetic queues and sequential ownership. No runtime or default changes were needed.
