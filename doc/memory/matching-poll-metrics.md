# Matching poll metrics on live servers

[Focused Actions run 53025601498](https://github.com/auenkr/temporal-rs/actions/runs/53025601498)
passed at `90af4676395d4725d7f82e3de7a5e866dde6b734` against Go
`6f1263af4e13f70502187053004d4680d582e043`. Select `matching_polls` with
`matching_poll_metrics=true`, one iteration, auto service choices and tracing
off. Only Matching swaps to Rust. The evals artifact contains the four
`poll-metrics-{go,rust}-{0,1}.json` snapshots.

Use one partition and disable the server's per-namespace worker in this
fixture. A fresh namespace without an eval SDK worker alone still showed
[three requests for one completed poll](https://github.com/auenkr/temporal-rs/actions/runs/53023542674)
on Go. The interceptor counts requests at entry and observes latency at
return. Scheduler and batcher workers can hold other polls open in the same
namespace. Handler metrics have no queue label to filter them out.

For each of Workflow and Activity the direct empty poll returned OK with an
empty protobuf. The subsequent Frontend poll delivered the expected workflow
ID. Both servers exposed the following cumulative counts per type.

| Series | After empty | After delivery |
| --- | ---: | ---: |
| service_requests | 1 | 2 |
| service_latency and service_latency_nouserlatency, each | 1 | 2 |
| poll_timeouts and poll_latency with poll_result=timeout, each | 1 | 1 |
| poll_success and poll_latency with poll_result=dispatch, each | 0 | 1 |

No service_errors series appeared. Successful handler series carried
namespace, operation and service_name with no separate status code label.
Queue latency used forwarded=false and partition 0. The eval filters the
exact namespace before dropping its random name, compares all remaining
nonempty labels and requires histogram buckets and sample counts.
See pinned Go common/rpc/interceptor/telemetry.go and
service/matching/pri_matcher.go for request and poll outcome semantics.

## Invalid queues and forwarded dispatch

[Extended run 53027889848](https://github.com/auenkr/temporal-rs/actions/runs/53027889848)
passed at `bd22152adcb5f869ae65eb5afad624bfe7d958dd` with the same settings
and Go pin. Two more snapshots per server follow the original phases.

- Phase 2 sends a nonnumeric partition suffix to both poll methods. Both
  return gRPC InvalidArgument. Each operation reaches three service requests
  and three samples in each handler latency histogram, with one
  `service_error_with_type{error_type=serviceerror_InvalidArgument}` and no
  `service_errors`. Queue counters and histograms remain unchanged. See
  common/tqid/task_queue_id.go and common/rpc/interceptor/request_error_handler.go.
- Phase 3 explicitly polls child 1 while writes target root 0. Each operation
  reaches five requests and five samples in each handler histogram. Each
  child records one `poll_latency` with `forwarded=true` and
  `poll_result=dispatch`. Each root records one `forwarded_per_tl`, one
  `local_to_remote_matches` and a second `poll_success`. The root does not
  duplicate the child poll latency. Both polls contribute to a single
  namespace-scoped `forwarded` series with `operation=AddWorkflowTask` and
  `service_role=matching`, as in service/matching/handler.go.

Both partitions share one Matching process in this scenario.

## Separate Matching owners

[Focused Actions run 53030117979](https://github.com/auenkr/temporal-rs/actions/runs/53030117979)
passed at `f2f14471e936ea4238b41267206be93f174ac97e` with the same Go pin.
Select `matching_hosts` with `matching_poll_metrics=true`, one iteration,
auto services and other modes off. The evals artifact has eight files named
`poll-metrics-<root implementation>-<child implementation>-<role>.json`.
Go/Rust, Rust/Go and Rust/Rust each matched Go/Go independently by role.

After Frontend and History saw both processes, both Matching resolvers had
to agree on a queue with root 0 on 7235 and child 1 on 7335 for both task
types. Explicit child polls received the expected workflow and activity
from root writes. Each scrape filters the measured namespace and checks
the queue name before normalizing it across runs.

- Both hosts recorded one request and one sample in each handler latency
  histogram per poll method. Neither reported a poll error or timeout.
- Only the child (9098) recorded `poll_latency`, once per type with
  `partition=1`, `forwarded=true` and `poll_result=dispatch`.
- Only the root (9097) recorded `poll_success`, `local_to_remote_matches`
  and `forwarded_per_tl` once per type on partition 0. Its namespace-scoped
  `forwarded` counter reached two under `operation=AddWorkflowTask`.

## Forwarded timeout, cancellation and replacement delivery

The [initial extended run](https://github.com/auenkr/temporal-rs/actions/runs/53032571687)
passed Go/Go. Rust/Rust reached the correct three handler requests and three
latency samples per method after child CancelOutstandingPoll, but its root
still showed one poll timeout per type where Go showed two.

Pinned Go service/matching/pri_matcher.go cancels the upstream call with
the child poll context. The root sees its request context end and increments
`poll_timeouts`. Rust can drop the RPC future before the matcher resumes.
The waiter now reports an abandoned forwarded poll after withdrawal when
there is no match and the queue is still running. Normal wait completion
already handles explicit cancellation and skips this drop path.

[Verification run 53035368546](https://github.com/auenkr/temporal-rs/actions/runs/53035368546)
passed at `31f071e525170d0fbadf94e5d176e191a48e3a8e` using the same
`matching_hosts` settings. The artifact now contains 32 snapshots, with
phase 0 through 3 appended to each role filename. All four pairings check
the following sequence independently for workflow and activity polls.

1. Confirm a unique worker on both hosts and the root forwarding count.
   Require an empty OK reply within the buffered five-second deadline.
2. Deliver work to a replacement poll.
3. Confirm a new outstanding poll on both hosts and the third forwarding
   receipt. Cancel by ID on the child and require an empty OK within 3s.
4. Deliver fresh work to a replacement poll. Both deliveries require matching
   workflow IDs, a shared run ID within each round, nonempty tokens, attempt
   one, workflow start event 3 and the scheduled activity ID.

Each owner ended with four requests and four samples per handler histogram
per type, including two poll timeouts. The child recorded two timeout
samples with `forwarded=false` and two dispatch samples with `forwarded=true`.
The root recorded exactly two successes and two local-to-remote matches per
type. No service errors or additional dispatches appeared.

These are separate processes on one runner with stable ownership during
each round. The check does not cover process loss during a poll, unexpected
failures, histogram boundaries, duration equality or OpenTelemetry export.

## Graceful child drain and planned replacement

[Focused run 53038004491](https://github.com/auenkr/temporal-rs/actions/runs/53038004491)
passed at `7196de537b87d4497d440d57df3046d7caa70b49` with the same pinned
Go and `matching_hosts` settings. The four starting pairs now produce 44
snapshots. Filenames identify the original root and child even after rejoin.

| Surviving root | Departing child | Replacement |
| --- | --- | --- |
| Go | Go | Go |
| Go | Rust | Go |
| Rust | Go | Rust |
| Rust | Rust | Go |

Phase 4 starts one empty workflow poll and one empty activity poll on child
1. Both must still be pending after distinct worker registrations and a
fifth forwarding receipt per type at root 0. SIGTERM must exit cleanly and
both RPCs must return empty OK with at least five seconds left on their
45-second deadline. Frontend and History must see one owner. Only the root
is scraped after exit. Each type gained one timeout, reaching three, and
remained at two successes. CancelOutstandingWorkerPolls found zero residual
waiters for each identity before replacement.

Phase 5 verifies a changed PID and the expected executable on the same
ports. Frontend and History must see two hosts and both Matching resolvers
must agree on the original queue's split for both task types. The new child
also reported zero old waiters. Strict first-attempt workflow and activity
receipts passed. Each root ended with six requests, six observations per
handler histogram, three timeouts and three successes per type. The fresh
child recorded one request and one forwarded dispatch per type.

No runtime change was needed. This covers a planned child drain with a
surviving root. It does not measure the departed child's final counters,
root replacement, crashes or sticky polls.

## Graceful root drain with a surviving child

[Focused run 53043431651](https://github.com/auenkr/temporal-rs/actions/runs/53043431651)
passed at `af6b9fbab5de2ef8b4586ed43d6113aeaf640543` against the same Go pin.
Select `matching_eviction` with `matching_poll_metrics=true`, auto services,
one iteration and other modes off. Default eviction remains unchanged.
The 44 snapshots use the starting **child then root** implementations in
their names because the primary now owns child 1. Go/Go restarts the Go
root, Go/Rust and Rust/Rust replace Rust with Go, and Rust/Go replaces Go
with Rust.

The first four phases retain the timeout, cancellation and delivery checks.
In phase 4 both pending polls reached the root before SIGTERM. Pinned Go
pri_matcher.go requeues a child poll locally when the parent returns empty.
Each child poll remained pending after clean root exit. Worker cancellation
on child 1 counted exactly one waiter per identity and returned an empty OK
poll. Repeated cancellation counted zero and poller history was clear.
Each surviving child recorded three cumulative timeouts per type.

The [initial Go control](https://github.com/auenkr/temporal-rs/actions/runs/53040950481)
missed the five-second workflow delivery limit immediately after resolver
agreement. The child logged connection refusals to 7335 after membership
returned. Phase 5 now also waits up to 30 seconds for the fresh root to
record a GetTaskQueueUserData request in the isolated namespace. This
establishes child connectivity before submitting work. Immediate delivery
at membership convergence remains unproven.

After PID, executable, routing and connectivity checks the new root had
zero old waiters. A single fresh poll per type delivered the expected work
within the original five-second limit, with matching IDs, nonempty tokens
and first attempts. The child ended with six handler samples per type and
three forwarded dispatch samples. The new root recorded one handler sample,
one forwarding receipt and one success per type. No production difference
was confirmed. The check excludes crashes and sticky queues.

## Early requests during planned root reconnection

[Focused run 53045931916](https://github.com/auenkr/temporal-rs/actions/runs/53045931916)
passed at `5ef48c68ec28f6d46ea65de04313398ed289ce70` with the same
`matching_eviction` poll metrics settings and pinned Go. A second isolated
namespace keeps the original control's exact counters and five-second
workflow and activity receipt gates intact. Its queue also resolves to
child 1 on the survivor and root 0 on the replacing peer.

Submit once immediately after Frontend, History and both Matching resolvers
converge. The first scrape after acceptance showed no control namespace
GetTaskQueueUserData request at any new root. The child poll started before
the first positive observation in all four cases. This marker measures
observed traffic and cannot pinpoint transport readiness.

| Child | Root change | Accepted | Poll began | Marker seen | Receipt from join | SIGTERM to receipt |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Go | Go to Go | 7 | 11 | 542 | 2155 | 2960 |
| Go | Rust to Go | 8 | 11 | 1557 | 2132 | 4416 |
| Rust | Go to Rust | 7 | 50 | 532 | 2384 | 2801 |
| Rust | Rust to Go | 11 | 14 | 818 | 2408 | 3730 |

All values are milliseconds from convergence except the last column, which
starts just before signaling the retiring root. It includes shutdown,
replacement, convergence and first delivery. It is an elapsed handover
interval, not proof of continuous unavailability.

Each workflow arrived on the first child poll within five seconds. All
receipts matched workflow and run IDs, first attempt, start event 3 and a
nonempty token. Closed history had exactly one task schedule, start, task
completion and workflow completion. No duplicate start or loss was observed.
Only empty OK replies permit another poll for the same run. That recovery
path was not exercised. The separate post-connectivity control passed too.
These are single samples. The earlier Go miss remains evidence that resolver
agreement alone cannot guarantee a first receipt. No production change was
justified. Crashes and sticky queues remain excluded.

## Repeatability of early requests

[Run 53048339451](https://github.com/auenkr/temporal-rs/actions/runs/53048339451)
passed at `a181981b1ad03e169fa8b27f8c81a78292667f44`. Use the root drain
settings above with `iterations=4`. This selects one bounded job with four
fresh process and database trials per pairing, including the workflow's
original Go baseline. Each trial compares its own Go snapshots. The 176
snapshots include the unchanged post-connectivity workflow and activity
checks. Trials 1 and 3 used untouched early queues. Trials 2 and 4 first
required a forwarded registration and explicit empty cancellation on that
queue before drain.

| Child | Departing root | First poll misses | Join to receipt ms, trials 1–4 | SIGTERM to receipt ms, trials 1–4 |
| --- | --- | ---: | --- | --- |
| Go | Go | 2/4 | 2442, 4924, 2164, 4923 | 3092, 5375, 2796, 5886 |
| Go | Rust | 2/4 | 33, 4925, 33, 4925 | 1132, 5741, 1095, 5383 |
| Rust | Go | 1/4 | 2508, 4960, 2223, 2182 | 3132, 5944, 2893, 2460 |
| Rust | Rust | 0/4 | 2580, 2390, 2298, 2509 | 3892, 2685, 2947, 3029 |

All 16 workflows completed with one schedule, start and completion each.
Five first polls returned empty OK after about 4.901 seconds, all on
preloaded queues. A second poll received each original task in 7–10 ms.
No submission was retried. Those five are first-poll misses even though
every eventual receipt was within five seconds of convergence. Each poll
kept its five-second bound. The uninterrupted post-connectivity control
also passed its original first-receipt checks in all trials.

The earlier Go failure used a preloaded queue and polled before submitting
work. In its logs both members were visible at 21:40:31.312 UTC and a
Matching client reported connection refusal at 21:40:31.429. In repeat
Go/Go trial 2 both members were visible at 22:46:14.007, followed by a
refused parent user-data fetch for the early queue at 22:46:14.553. All
these timestamps are from December 31, 2026. Go pri_matcher.go forwardPolls
and Rust matcher.rs forward_polls both disable forwarding for the current
poll after an ordinary forwarding error and requeue it locally. That is
consistent with an empty first poll and immediate second receipt. The
logs do not prove the precise failure of each RPC. The user-data marker
was absent at acceptance throughout, and some receipts preceded it, so
it is not an exact transport readiness timestamp. The observed miss split
is too small to establish a Rust-specific difference. No runtime change
was justified. The SIGTERM interval includes planned shutdown and rejoin.

### Paired preloaded root replacement, December 31, 2026

[Focused run 53051884741](https://github.com/auenkr/temporal-rs/actions/runs/53051884741)
passed at `40ddb477e309cd4f7554fedb1d00ea10a5af196c` against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Select `matching_eviction`,
`matching_poll_metrics=true`, `iterations=3` and auto roles. The artifact
contains 132 poll metrics files. Each sequential graceful root replacement
paired two separate namespaces and queues on the same owners. Both registered
and cancelled a forwarded poll before drain. After resolver convergence the
harness started two new workflows concurrently and polled one at the new
root and one through the surviving child. This measures preloaded queues
with newly submitted work, not persistence of tasks submitted before drain.

| Surviving child | Departing → new root | Direct first receipts | Forwarded first receipts | Empty forwarded trials |
| --- | --- | --- | --- | --- |
| Go | Go → Go | 3/3 | 0/3 | 1, 2, 3 |
| Rust | Go → Rust | 3/3 | 3/3 | none |
| Go | Rust → Go | 3/3 | 2/3 | 1 |
| Rust | Rust → Go | 3/3 | 3/3 | none |

Times below are milliseconds from shared resolver convergence. Load is the
first successful stats sample using `OnlyIfLoaded` every 25 ms. Backlog is
the first positive approximate count. The marker is the first observed
control user-data request at the replacement. Receipt is the poll response.

| Miss | Direct receipt | Forwarded poll began | Root load | Backlog | Marker | Forwarded receipt |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Go-Go 1 | 2408 | 16 | 936 | 2122 | 1397 | 4923 |
| Go-Go 2 | 40 | 17 | 1293 | 1293 | 1664 | 4925 |
| Go-Go 3 | 2346 | 34 | 1144 | 2125 | 1498 | 4942 |
| Go-Rust 1 | 2546 | 24 | 470 | 2585 | 777 | 4932 |

All four queues showed backlog while the first forwarded poll was still
open. Each returned empty OK after about 4.901 seconds. Only that response
allowed a retry, which delivered the original run in 6–7 ms. All 24 workflows
passed the unchanged five-second per-poll limit, identity, token, attempt 1,
start event 3 and single schedule, start, task completion and workflow
completion checks. A `-1` sample means unobserved. Fast dispatch can finish
between samples. The traffic marker was absent at acceptance in every case
and cannot establish readiness of an individual forwarding connection.

The misses were confined to forwarding through a surviving Go child in this
sample, including all three Go-only controls. Separate queues and sampled
stats cannot identify the precise failed RPC. Three trials per pairing do
not establish a general implementation difference. No Rust runtime change
was justified. Abrupt failures and concurrent replacements remain outside
this comparison.

### Concurrent polls over a persisted root backlog, December 31, 2026

[Focused run 53055643200](https://github.com/auenkr/temporal-rs/actions/runs/53055643200)
passed on `e83b41948079bc0d8d3f7b1a9081d4c85f1097a0` against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Use `matching_eviction`,
`matching_poll_metrics=true`, `iterations=2` and auto roles. Two trials per
pair used fresh databases and processes. The 88 metrics snapshots include
all existing phases and per-role comparisons. Checkpoint cadence was unchanged.

After registering and cancelling a forwarded poll, submit 24 independent
workflows to the same root before SIGTERM. Decode all matching PostgreSQL
rows across `tasks` and `tasks_v2`, require the exact namespace, root key,
task ID and workflow/run set, then compare the ordered rows byte for byte
once owners converge. Four private child pollers run six waves of four
receipts. A successful empty response alone permits another poll for a slot.
Each RPC must return within five seconds. First polls began 30–33 ms after
convergence, including the SQL comparison. Drain times include all workflow
task completions and are measured from that same convergence point.

| Surviving child | Departing → new root | First wave filled by trial | First RPC range (ms) | Batch drain by trial (ms) |
| --- | --- | --- | --- | --- |
| Go | Go → Go | 0/4, 0/4 | 4901–4912 | 5380, 5111 |
| Rust | Go → Rust | 4/4, 4/4 | 9–28 | 246, 323 |
| Go | Rust → Go | 4/4, 0/4 | 15–31, 4901–4911 | 211, 5097 |
| Rust | Rust → Go | 4/4, 4/4 | 15–37 | 201, 215 |

All 12 empty first responses clustered in three handovers through Go
children, including both pinned Go controls. The second polls took 5–15 ms.
There were no later empty waves. Concurrent polls share a connection path
and handover, so these are three affected handovers out of eight. This
sample does not identify an individual transport failure or establish a
Rust regression. No production code changed.

All 192 unique receipts matched the workflow and run, had a usable token,
attempt 1 and started event 3. After the existing metrics checks each new
root underwent a second graceful restart with the same implementation.
Every direct root poll returned empty in 4901–4902 ms, each loaded root
reported zero backlog and drained readers, and every history contained one
schedule, start, task completion and workflow completion. This verifies
logical drain across restart. Physical deletion of acknowledged rows,
abrupt loss and simultaneous owner changes were outside this check.

### Physical PostgreSQL cleanup with refill, January 1, 2027

[Focused run 53060602029](https://github.com/auenkr/temporal-rs/actions/runs/53060602029)
passed at `88e23c76a469985451b2d1fcf45bfbefd6306878` against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Select `matching_eviction`,
`matching_poll_metrics=true`, `iterations=1` and auto roles. Each of the
four initial owner pairings ran once with fresh PostgreSQL storage. Only
sequential graceful replacements were exercised.

The [first control](https://github.com/auenkr/temporal-rs/actions/runs/53058569163)
failed a probe assumption that refill must checkpoint an advancing ack.
Pinned Go `common/persistence/sql/task_v1.go` CreateTasks inserts tasks and
locks the lease but returns `UpdatedMetadata: false`. Even after the five
second metadata append interval, a SQL append need not persist the in-memory
ack. The corrected probe requires monotonic durable ack below pending IDs,
checks the top-level and subqueue-zero copies agree, and requires ack through
the last refill at graceful stop and again after restart.

Go `service/matching/pri_task_reader.go` and Rust `backlog/fifo_reader.rs`
consider deletion on acknowledgement. After 20 of 24 original receipts,
wait 16 seconds across the default 15-second deletion interval, then append
five workflows before polling the four remaining original tasks. All four
pairings had 24 original rows plus five new rows at refill. The next snapshot
had three original rows and all five new rows unchanged. After four more
receipts no original rows remained. Wait another 16 seconds before the
single final poll to trigger cleanup independently. These waits are outside
RPCs. The five-second per-poll deadline and normal server cadence remain.

| Child | Departing → replacement root | Ack at refill | Last task ID | Ack stopped and restarted |
| --- | --- | ---: | ---: | ---: |
| Go | Go → Go | 0 | 100005 | 100005 |
| Rust | Go → Rust | 0 | 200005 | 200005 |
| Go | Rust → Go | 0 | 200005 | 200005 |
| Rust | Rust → Go | 0 | 100005 | 100005 |

Compare each checkpoint to its own allocated IDs across lease gaps. The
persisted estimate was 24 at refill despite nine pending tasks, then zero
at stop and restart. Both `tasks` and `tasks_v2` had zero matching rows
before shutdown, after shutdown and after restart. All 116 workflows passed
exact receipt and single history event checks. Four initial polls returned
empty together through the Go child replacing a Rust root and recovered on
retry. No Rust runtime divergence was confirmed. All observed task rows used
the default priority store. Fair-queue deletion remains untested here.

### Fair PostgreSQL cleanup with three keys, January 1, 2027

[Focused run 53063653036](https://github.com/auenkr/temporal-rs/actions/runs/53063653036)
passed on `368826b03563edf7a61897a97b10c1281a53bc94` against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Select `matching_fair_cleanup`
for one isolated cleanup trial per pairing. This selects the existing root
replacement harness with poll metrics, a single write partition and fairness
enabled in the disposable cluster. Checkpoint and deletion cadence and the
five-second RPC limit are unchanged. Only private test queues are inspected.

Cycle 24 initial and five refill workflows through equal-weight keys amber,
blue and cyan. Compare the actual PostgreSQL `tasks_v2` pass and ID with
each serialized `AllocatedTaskInfo`, verify each workflow's assigned key,
reject priority rows and track the original payload through every snapshot.
Pinned Go `service/matching/fair_level.go` compares pass first and task ID
second. A missing completed row must lie below every retained level. Pending
rows must remain intact, and a deleted prefix cannot reappear. Fair polling
can interleave the refill with older work. Physical survival and delivery
are checked separately. A retained row can already have been delivered.

All four pairings showed 24 original rows plus all five refill rows at
refill. After the next four receipts the deleted prefix ended at (7000, 21).
Three original rows and all five refill rows remained, with (8000, 22) the
lowest pending level. All eight rows still existed with one pending task.
The final receipt after the second 16-second pause left both stores empty.
The persisted `task_queues_v2` subqueue-zero `FairAckLevel` remained (0, 0)
at refill and matched the greatest allocated level at stop and restart.

| Surviving child | Root transition | Final (pass, task ID) | Histories verified |
| --- | --- | --- | ---: |
| Go | Go → Go | (8000, 200005) | 29 |
| Rust | Go → Rust | (8000, 100005) | 29 |
| Go | Rust → Go | (8000, 200005) | 29 |
| Rust | Rust → Go | (8000, 200005) | 29 |

Both Go-child handovers returned four empty first polls and recovered on
retry. Every workflow matched its run, token, attempt and started event,
with one schedule, start, task completion and workflow completion. All four
restarted roots returned empty and reported zero backlog and drained readers.
No Rust divergence was confirmed. This covers sequential graceful changes,
one sample per pairing and equal weights. Unequal weights, store migration,
other persistence engines and abrupt failure remain outside this result.

### Unequal fairness weights across graceful replacements, January 1, 2027

[Focused run 53066972136](https://github.com/auenkr/temporal-rs/actions/runs/53066972136)
passed on `0a292ad17372c1ca300887b4b589830f3e9bd464` against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Select `matching_weighted_cleanup`
for one private PostgreSQL trial per pairing. It reuses the fair cleanup
layout, checkpoint cadence, five-second poll limit and strict receipts.

Following Go `fair_task_writer.go` pickPasses and `counter/map.go`
getPassWithOverflow, replay each key's passes in allocation order. For these
positive weights the increment is 1000 divided by weight. The next pass is
the greater of the completed prefix's pass and the previous key count plus
that increment. Check weights in the serialized tasks and passes in both
SQL and protobuf. All four initial batches had eight rows per key.

| Key | Weight | Initial passes | Refill passes |
| --- | ---: | --- | --- |
| amber | 1 | 1000 through 8000 by 1000 | 4000, 5000 |
| blue | 2 | 500 through 4000 by 500 | 4000, 4500 |
| cyan | 4 | 250 through 2000 by 250 | 4000 |

After 20 receipts the completed prefix ended at (4000, 23). All five
refills sorted below the maximum original level. The first deletion ended
at (4000, 200001) for Rust child / Go departing root, and (4000, 100001)
for Go/Go, Go/Rust and Rust/Rust. It removed one completed refill alongside
20 original rows. Four original and four refill rows remained. Every pending
row survived byte-for-byte. The final acknowledgement at graceful stop and
restart was (8000, 22) in all four cases, demonstrating why a maximum task
ID alone is insufficient. Both task tables emptied and the restarted roots
reported drained readers and zero backlog.

All 116 workflows, including 20 refills, had exact receipts and one schedule,
start, task completion and workflow completion. Both Go-child pairings had
four empty initial polls and recovered on retry. No Rust divergence was
confirmed. No persisted top-key counters were present at rejoin, so nonempty
counter restoration remains unverified. This checks pass allocation and
cleanup for three weights, not long-term throughput shares or abrupt loss.

### Restoring persisted fairness counters, January 1, 2027

[Focused run 53070218823](https://github.com/auenkr/temporal-rs/actions/runs/53070218823)
passed at `e05d1caea9d11081f8f40c0f3eb0f1dd56ee04fe` against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Select `matching_counter_restore`.
Only this mode uses Rust → Rust for the Rust/Rust pair, covering all four
root transitions. A fresh private queue and database were used per pair.

Pinned Go `fair_task_writer.go` and Rust `backlog/writer.rs` sample the
counter after a write when the one-minute timer with 10% jitter has elapsed.
Wait 68 seconds after submitting 23 workflows and submit the 24th to trigger
sampling. Keep the normal checkpoint and deletion settings. Read PostgreSQL
`task_queues_v2` subqueue-zero `TopKFairnessCounts` after graceful shutdown,
before starting the next owner, and again after rejoin. Both snapshots in
all four trials held exactly the three per-key maxima from `tasks_v2` with
zero fair ack. No counters were injected. After 20 receipts the completed
prefix reached (4000, 23). The five new rows matched the pinned Go pass rule.

| Key | Weight | Stored counter | Refill passes |
| --- | ---: | ---: | --- |
| amber | 1 | 8000 | 9000 |
| blue | 2 | 4000 | 4500 |
| cyan | 4 | 2000 | 4000 |
| delta | 1 | absent | 4000, 5000 |

Amber and blue distinguish restoration from reset. Fresh delta starts at the
completed prefix despite sharing amber's weight. Cyan's prior pass plus its
stride falls below the prefix, so its refill alone cannot prove restoration.

| Root transition | Surviving child | Empty first polls | Ack at stop and restart |
| --- | --- | ---: | --- |
| Go → Go | Go | 4 | (9000, 200001) |
| Go → Rust | Rust | 4 | (9000, 100001) |
| Rust → Go | Go | 4 | (9000, 100001) |
| Rust → Rust | Rust | 0 | (9000, 200001) |

All polls met the five-second deadline. Three handovers needed retries after
empty successful replies, including one with a Rust child. All 116 workflows
had exact receipts and one schedule, start, task completion and workflow
completion. The first deletion left four original rows and four refill rows
per trial. Every pending row survived. Both task tables emptied and all
restarted roots reported zero backlog and drained readers. No Rust divergence
was confirmed. One trial per transition does not establish a latency rate.
Counter eviction above the default 100-key map limit, abrupt loss, and other
storage engines remain outside this PostgreSQL comparison.

### Default fairness counter eviction, January 1, 2027

[Focused run 53073409071](https://github.com/auenkr/temporal-rs/actions/runs/53073409071)
passed at `5d551735d20ca0fa98bde1ba54ba61df5c5aeaa3` against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Select `matching_counter_eviction`
for one private PostgreSQL trial per root transition. This uses the default
100-key map limit, checkpoint and cleanup cadence and five-second poll limit.

Wait for 100 distinct weight-one tasks at pass 1000 in `tasks_v2`. After
68 seconds submit a weight-0.5 key at pass 2000. Go `counter/map.go` admits
the higher count by evicting a minimum. `counter/hybrid.go` then seeds a
count-min sketch from that heap. Require exactly 100 unique counters in
`task_queues_v2` after graceful stop and the identical set after rejoin,
with the promoted entry and 99 valid tied entries. Select the missing key
from each actual snapshot. All four trials omitted `tie-000` and used
`tie-001` as the retained control. The identity of the minimum is unconstrained.

After 20 receipts, serialize four refill writes with SQL barriers. Every
pairing produced these passes in allocation order.

| Key | Persisted pass | New pass |
| --- | ---: | ---: |
| Retained tied key | 1000 | 2000 |
| Promoted key | 2000 | 4000 |
| Evicted tied key | absent | 1000 |
| Fresh key | absent | 1000 |

The first three passes are exact. The third write causes overflow again.
The fresh probe can encounter sketch collisions. Pinned Go `counter/cmsketch.go`
takes the minimum over active rows. The only possible cell values immediately
after seeding are 0, 1000, 2000 or 4000, so the probe accepts only those
values plus the 1000 stride. No collision inflation occurred in this run.

Go → Go, Go → Rust, Rust → Go and Rust → Rust each verified 105 matching
receipts and histories with one schedule, start, task completion and workflow
completion. Only Go → Go required four empty first-poll retries. The first
range deletion left 80 original rows and all four refill rows. No pending
row disappeared. Both stores emptied and each fresh root reported zero
backlog and drained readers. The final fair checkpoint stayed at (4000, 100002)
for Go → Go and (4000, 200002) elsewhere across the second restart. No Rust
divergence was confirmed. Larger sketch growth, reseeding, sustained collision
behavior and abrupt loss were outside this one-overflow comparison.

### Sustained sketch growth and reseeding, January 1, 2027

[Focused run 53076816065](https://github.com/auenkr/temporal-rs/actions/runs/53076816065)
passed on `1d135e5d2135c4f27a3ccf37d7d2586924257ad2` against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Choose `matching_sketch_load`.
Only the disposable Actions builds use the Go overlay and Rust source
instrumentation in `evals/scripts/matching-sketch.py`. Both call the live
private queue's existing hybrid counter, retaining default production
hashing, growth, reseeding, checkpoint and deletion settings.

The 101st real write on the departing root and third refill on the new
root each drive 32,768 rounds of 32 rotating customer keys out of 4,096
and three frequent keys with weights 1, 2 and 4. That is 1,146,880 added
counter calls per owner and 9,175,040 overall. These calls create no extra
workflow or SQL rows. They run as a burst inside a writer. The separate
end-to-end workload has 105 real workflows per handover. Do not infer
workflow throughput or RPC latency under millions of write requests.

Sample actual width and shadow index after every round. Count a rotation
only when width stays unchanged, since growth can itself reset the shadow.
Both implementations started at width 100 and used the normal 250,000-op
reseed interval. Each trace must grow, rotate at least twice and keep each
frequent key's pass increase within 5% of 4,096 times its stride in seven
consecutive windows after one warm-up window. The tolerance is an eval
choice. Random hash collisions can change absolute passes and final widths.

| Root transition | Width before → after replacement | Growths before → after | Rotations before → after |
| --- | --- | --- | --- |
| Go → Go | 3829 → 5743 | 9 → 10 | 4 → 4 |
| Go → Rust | 5743 → 5743 | 10 → 10 | 3 → 3 |
| Rust → Go | 5743 → 5743 | 10 → 10 | 4 → 3 |
| Rust → Rust | 3829 → 5743 | 9 → 10 | 4 → 4 |

The largest relative window error across 168 checks was 1/4096 (0.0244%)
on the departing Rust root in Rust → Go. Go's measured windows had zero
error. Each new owner restored all 100 persisted entries and assigned the
three real refill passes from the prior counts plus their exact strides.
The fourth refill verified the live weight-one counter after the second
burst. All 420 real workflows had one exact receipt and one history start
and completion. Both Go-child transitions retried four empty first polls.
All RPCs met the five-second poll bound. Both SQL stores emptied, and each
final fair acknowledgement survived restart with no replay. No production
fix was indicated. This sample measures frequent-key pass growth, not a
bound on every cold key or a guarantee of long-run worker dispatch shares.

## Cold and returning keys under a hot backlog, 2027-01-01

`matching_cold_keys` selects the private fair cleanup queue and runs two
independent trials of all four graceful root transitions. Each trial starts
with a Go control and uses fresh processes and databases for each pairing.
No sketch instrumentation runs here. All 137 entries per queue are real
workflows. After 100 tied keys and one promotion, the test identifies the
actual key omitted from the departing top 100 and verifies the replacement
restores exactly those 100 counters. After 20 receipts it queues a retained
key, 33 more promoted tasks (weight 0.5), the omitted key and a fresh key.
SQL confirms allocation order and passes before polling resumes.

Positions count validated responses in arrival order across four concurrent
pollers. The two probes are identified by workflow ID, since the omitted key
also has an original task. Each must arrive by position 116 with at least 16
hot receipts outstanding and no more than two poll waves later than its
same-trial Go control. These are empirical regression thresholds. The load
is finite and does not measure indefinite starvation or steady-state shares.

[Actions 53080028700](https://github.com/auenkr/temporal-rs/actions/runs/53080028700)
passed on `dd2f4652f` against Go `6f1263af4e13f70502187053004d4680d582e043`.
Both trials of Go → Go, Go → Rust and Rust → Go delivered the returning
key at 101 and the new key at 102, each at pass 1000 with 34 hot receipts
outstanding. Rust → Rust matched those positions in trial two. In trial one
its returning key was identical but the fresh key received pass 2000 and
arrived at 104 with 33 hot receipts outstanding. This is consistent with a
seeded sketch collision and stayed in the same four-poller wave. No probe
starved. All eight queues omitted tie-000, so victim diversity is untested.
All 1,096 workflows had one validated receipt and exact history counts.
Final acknowledgements survived restart, both task stores emptied, and
all eight direct restart polls were empty with zero backlog. No production
change was indicated.

## Distinct weighted victims during bounded replenishment, 2027-01-01

`matching_cold_stream` extends the real-workflow cold-key comparison. It
keeps the private fair queue, default checkpoint and deletion intervals,
four pollers, strict receipt checks and same-trial Go control. Trial one
places `tie-000` first at weight 2. Trial two rotates the starting key to
`tie-037` and places `tie-036` last among the 100 initial keys at weight 4.
SQL barriers and task IDs verify those positions. The other 99 keys have
weight 1. Pinned Go `fair_task_writer.go` computes the stride from weight,
so the unique minima are 500 and 250. A promotion at pass 2000 must evict
that minimum. Both checkpoints must omit the intended victim. After 20
receipts the returning key uses the completed pass floor of 1000, following
`counter/map.go` and `counter/hybrid.go`.

One more real hot workflow is submitted after every four receipts from 24
through 116 inclusive. Each of the 24 writes must be visible in SQL before
the next wave, with an increasing ID and a 2000 pass increment. Both probes
must arrive after the first addition and by receipt 116, before the final
addition. The earlier hot backlog and Go-relative bounds still apply. This
is bounded, wave-paced replenishment without an asynchronous producer or
instrumented counter traffic. It tests continued arrivals during drain,
not an indefinitely overloaded queue.

[Actions 53084577107](https://github.com/auenkr/temporal-rs/actions/runs/53084577107)
passed on `d8b504a93` against Go `6f1263af4e13f70502187053004d4680d582e043`.
Go → Go, Go → Rust, Rust → Go and Rust → Rust each evicted `tie-000`
in trial one and `tie-036` in trial two. All eight queues delivered the
returning and fresh probes at positions 101 and 102 respectively, both at
pass 1000 with 54 hot tasks outstanding. Twenty additions had persisted
and four more followed. All 192 replenishments passed the SQL checks,
ending at pass 116000 on every queue. Each queue drained 58 hot workflows
among 161 total. All 1,288 real workflows passed exact receipt and history
checks. Both SQL task tables emptied, the final acknowledgement survived
restart and all eight restart polls were empty with zero backlog. No Rust
fix was indicated. Each insertion order was tested once per pairing.

## Bounded overload with weighted probes, 2027-01-01

`matching_cold_overload` reuses the dedicated fair queue and graceful
replacement controls from `matching_cold_stream`. It submits five real
hot workflows after each four successful receipts for 24 waves. Every
pending workflow must have a distinct matching SQL row before the next
wave. Completed rows awaiting deletion are excluded. The outstanding
count must grow by one per wave. The check sorts each new group by SQL
task ID because History may dispatch in a different order from submission.
It requires a 2000 pass increment per hot write across and within waves.
The drain crosses the initial refill count a second time, so the initial
pass replay also checks the total submitted count to identify that phase.

Trial one uses weight 2 for returning `tie-000` and 4 for `fresh`. Trial
two uses weight 4 for returning `tie-036` and 2 for `fresh`. The fresh key
can encounter a seeded counter. Its pass check uses the actual stride
and the completed floor of 1000. Both probes must arrive during load
by receipt 116, no more than two waves behind the same-trial Go control.
The producer is paced by completed waves and stops at a fixed cap. This
measures overload by arrivals per receipt, not requests per second or
behavior under unbounded load.

[Actions 53088782011](https://github.com/auenkr/temporal-rs/actions/runs/53088782011)
passed on `7873a5192` against pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
Both weight orders passed for Go → Go, Go → Rust, Rust → Go and Rust → Rust.
Each queue grew from 117 to 141 outstanding workflows over 120 additions
and 96 receipts. The returning and fresh probes arrived at positions 101
and 102 respectively at pass 1000 in every trial. Both arrived after 100
additions with 134 hot tasks outstanding, before the last 20 additions.
All 960 additions across the eight queues passed their SQL checks. Each
queue reached hot pass 308000 and drained all 257 workflows. All 2,056
receipts and histories passed exact checks. Both task tables emptied,
final acknowledgements survived restart and all eight restart polls were
empty with zero backlog. No production change was indicated.

## Late weighted arrivals across a queued handover, 2027-01-01

`matching_late_overload` first restarts the same root implementation to
identify the actual victim of top-100 eviction. It holds back the returning
and fresh workflows from the initial refill. Eight waves of five hot arrivals
per four receipts grow the SQL-confirmed pending set from 115 to 123.
Polling pauses for 68 seconds before insertion so the next write samples
counters after the ordinary jittered timer in pinned Go `fair_task_writer.go`.
This pause is excluded from probe delay. The synthetic scenario and drain
budgets each allow two extra minutes for that interval and a second graceful
handover. Server defaults, per-poll limits and receipt checks stay unchanged.

At 52 completed receipts, the harness serializes both new SQL allocations.
The returning key ties the floor and triggers migration without displacing
a top entry according to `counter/map.go` and `counter/hybrid.go`. The fresh
key follows that sample. With 125 outstanding tasks the harness stops the
root, checks the fair acknowledgement and all 100 counters, replaces the
process, waits for both resolvers and the queue owners, and checks the
checkpoint and pending bytes before polling again. Later hot writes must
continue from the sampled pass of 148000 in increments of 2000.

Delay in receipt positions is one-based from insertion, with the original
absolute limit of 116 and two-wave allowance against the same-trial Go
control. Elapsed delay runs from each SQL confirmation through receipt
processing, including replacement and reconnection. Wall times are recorded
for comparison without treating one observation as a latency guarantee.

[Actions 53093248264](https://github.com/auenkr/temporal-rs/actions/runs/53093248264)
passed on `3eac7382b` against Go `6f1263af4e13f70502187053004d4680d582e043`.
Every transition delivered the returning and fresh probes at the 49th and
50th receipts after insertion (absolute positions 101 and 102). Elapsed
milliseconds below list returning / fresh in each trial.

| Root transition | Weights 2 / 4 | Weights 4 / 2 |
| --- | ---: | ---: |
| Go → Go | 7021 / 6993 | 6398 / 6368 |
| Go → Rust | 6599 / 6572 | 4781 / 4752 |
| Rust → Go | 6436 / 6408 | 7581 / 7555 |
| Rust → Rust | 4356 / 4325 | 4598 / 4571 |

Each queue grew from 115 to 123 before insertion, held 125 tasks at
handover and reached 141 after wave 24. All 100 counters survived at
the expected values. The checkpoint was pass 1000 with ID 52 in trial
one and ID 51 in trial two. The hot pass advanced from 148000 to 308000.
All 2,056 workflows passed receipt and history checks. Both task tables
emptied, the final acknowledgement survived restart and all eight restart
polls returned empty with zero backlog. No production fix was indicated.
