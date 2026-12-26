# Matching dispatch and queue updates

Actions Evals 51936169243 passed on `e06bd9311732790b6845de45e8031b0dc052fae8`
(`wip/m11-matching-dispatch`, M5 trace base `b9448575`). Dispatch `evals.yml`
with `scenario=matching_dispatch`, `matching_trace=true`, `iterations=3`,
`matching=rust`, `frontend=go`, `history=go`, `worker=go`. The all-Go and
Matching-only swap use separate disposable PostgreSQL databases and the same
pinned Go peers. No production changes were needed.

Each side completed 432 distinct first-attempt activities across six queues.
One partition, fairness on, 72 stored activities per queue before four pollers
start. The SQL count is a readiness barrier, not an ack or storage comparison.

- Queue API 8 RPS overrode worker 1 RPS. With 3:1 weights the first 36
  responses always split 27:9. First-to-last span was 7.874–7.882 s Go and
  7.875–7.878 s Rust. The trailing light-only drain is expected after the
  heavy key empties; the starvation check only covers the competitive prefix.
- Queue API 100 RPS with default 3 RPS per key and equal weights gave 18:18
  in every prefix and about 10.67 s overall on both sides. The test checks
  each key's span independently. Response order can vary across pollers.
- `UpdateTaskQueueConfig` returned the requested limits and queue reason and
  identity. Direct deprecated `UpdateFairnessState(V0)` returned an empty
  response, preserved the described config and did not disable fair dispatch.
  This matches the pinned Go handler's no-op contract, not a migration RPC.
- The `matching-trace` artifact contains both calls.tsv files and the paired
  report. Both update methods had 6 calls per side with matching OK statuses
  (frontend and evals respectively). Nine of 44 methods were observed with
  identical caller/window/status sets. Counts can include retries/background
  traffic; activity polls were 470 vs 472, not the delivery count.

This is bounded backlog evidence, not a guarantee under continuous arrivals,
multiple partitions, failover, live rate changes or other persistence engines.

## Two partitions with ongoing arrivals and a live rate increase

Actions Evals 51938224861 passed on `1854d793c6a3e5ed475a15e7694565faeed0f5e0`
(`wip/m11-matching-stream`). Use the same trace and service inputs as above
with `scenario=matching_stream`, three iterations. No production changes.

Each iteration requires 72 seed tasks across two distinct PostgreSQL queue
IDs before starting 12 pollers. Eighteen further workflows submit eight
activities every 500 ms. The queue cap changes from 8 to 24 RPS after 48
deliveries, strictly between arrival waves. Both sides checked 648/648
expected activity IDs against their workflow/run and first attempt, rejected
duplicates, and completed all tokens. M5 trace recorded 648 AddActivityTask,
686 PollActivityTaskQueue and six UpdateTaskQueueConfig calls per side; all
eight observed RPCs had identical caller/window/status sets.

- First to 48th delivery (including initial burst): Go 4.748–4.751 s,
  Rust 4.748–4.751 s. Update acknowledgement to delivery 168: Go 5.052–5.064 s,
  Rust 5.060–5.065 s. Both track the new aggregate cap, not 24 RPS per partition.
- With 3:1 weights, the heavy key took 73/72/72 of the first 96 deliveries
  in Go and 69/72/72 in Rust. No run of 18 consecutive responses for either
  key in this prefix. Random routing and concurrent RPC completion mean
  identical order is not the contract. No reproducible behavioral gap found.
- This covers a bounded stream, a rate increase, and two logical partitions
  on one Matching host. It does not test rebalancing, a rate decrease, or
  indefinite starvation freedom. SQL checks only establish seed readiness.

## Live decrease, clearing and recovery

Actions Evals 51940691442 passed `matching_recovery` on
`1c58cc946f8cc2127b6e5620c43ef25c162388b0` (`wip/m11-matching-recovery`),
same trace inputs, three iterations per side. The two-partition stream now
also supports a decrease from 24 to 8 RPS at delivery 48. At delivery 88
the API removes the queue and key caps and the H weight override. The clear
uses present updates with absent limits, not absent updates or zero rates.
The workers advertise 16 RPS throughout. H tasks retain their own weight 3;
this verifies override removal in config, not reprioritization of stored tasks.

- Go/Rust first 48 spans were 0.916–0.918 s with the initial burst. The next
  40 took 4.562–4.563 s Go and 4.561–4.562 s Rust. The next 80 after clearing
  took 5.022–5.148 s Go and 5.144–5.148 s Rust, consistent with worker fallback.
- Poll permits stop at 168 responses, with all waves submitted and 48 IDs
  pending. SIGTERM and restart changed only the Matching PID each time.
  Before resuming polls, DescribeTaskQueue returned the complete cleared config
  including metadata, protobuf-equal to the pre-restart update response.
  The last 48 drained in 2.260–3.100 s Go and 2.139–2.638 s Rust after resuming.
  All 648 unique expected activities per side passed workflow/run/attempt
  checks and completion, including 144 per side delivered after restart.
- Trace artifact 17909053047: 648 AddActivityTask and 9 UpdateTaskQueueConfig
  calls each. Nine of ten observed methods had equal caller/status sets, not
  equal counts (activity polls 1161 Go vs 793 Rust). Background PollNexusTaskQueue
  had only partial status overlap (135 vs 14); this is not a Nexus parity test.
  No dispatch discrepancy requiring a production change was demonstrated.

This isolates graceful backlog recovery, not crashes or lost poll responses.
The run exercised the recovery variant, not a rerun of the rate-increase control.
