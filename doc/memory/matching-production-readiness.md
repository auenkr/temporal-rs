# Matching production readiness, 2026-12-31

**Decision.** The evidence supports substituting Rust Matching in the tested
configurations. Unrestricted production rollout remains unverified. In
particular, a live worker can miss a workflow task that History has started
when a sticky poll forwarder retires. The workflow in the trace recovered
after its task timeout. Treat this as a delivery risk wherever an extra
task timeout is unacceptable. The comparison with Go for that race is open.

This assessment uses main `5db38985fce1fc1c9f9efdb19ae093e4c1ea869a` and
Go `6f1263af4e13f70502187053004d4680d582e043`. The focused results below
span several revisions. The later receipt and delayed-reply experiments
are on separate branches. No deployment or new run was part of this review.

## Evidence for substitution

| Area | What passed | Boundary |
| --- | --- | --- |
| Integrated services | [Full CI 53004157658](https://github.com/auenkr/temporal-rs/actions/runs/53004157658/job/164130948615) verified 23 reports across eight lanes, each with the same 22 passing scenarios, including Matching alone and mixed service combinations. | These are repeated service combinations of 22 scenarios. The focused fault probes below have their own evidence. |
| RPC surface | [Descriptor comparison 51958033352](matching-trace.md) paired all 44 method names by caller, window and status at `7b1a7a8f`. | A shared status per method leaves differences in background polls, heartbeats, retry counts and unexercised inputs possible. |
| SDK and restart | [Acceptance 51931389892](m3-matching-acceptance.md) checked executable identity, both SDKs, live restart and 24 backlogged queues with Go peers. | Single-host PostgreSQL, loopback and no auth. Timing samples do not establish a latency objective. |
| Mixed owners and task recovery | [Concurrent dispatch crash 52939449656](matching-dispatch-crash.md) completed 256 workflows once across four takeover orders. Only the 21 interrupted starts required a second attempt. [Managed drain 52988807818](matching-partition-scale-dispatch.md) preserved 48 queued tasks per pairing and routed 12 subsequent workflows to the root. | A durable completion can follow a missing response. Inspect scheduled IDs, starts, poll receipts and completions separately. |
| Rate limits and fairness | [52999147692](matching-rate-resume.md) checked a zero-rate pause, four waiting polls, queue-only resume and reversed key weights. Each implementation drained 216 distinct first attempts. | One partition with fixed key settings. Changing key budgets during a backlog and sustained saturation remain open. |
| History delivery | [52977153760](matching-raw-dispatch-hosts.md) checked 32 direct and forwarded workflows across all owner combinations and two alias mappings. [52968930530](matching-query-raw-pages.md) checked event continuity and typed values with Rust continuation services. | Stable membership during raw forwarding and sequential namespace mappings. No concurrent alias reassignment or proof of identical wire serialization. |
| Nexus | [51945805531](matching-nexus.md) checked interrupted dispatch, late completion rejection, forwarding counters and endpoint takeover. | Owner loss occurred after forwarding. Simultaneous dispatch loss and asynchronous external callback recovery remain open. |
| Persistence and replication | [Quorum admission 51952704712](matching-quorum-rpc.md) distinguished loaded, warm and cold queues. [Destination outage 51951066928](matching-replication.md) recovered routing updates in all four pairings. | Disposable Cassandra RF3 with PostgreSQL visibility and intact volumes. Source quorum loss, prolonged outages and multi-DC failover remain open. |

## Confirmed differences with corrective evidence

These historical findings had a specific Go control and a corresponding Rust
change. They should remain regression checks.

| Finding | Corrective evidence |
| --- | --- |
| Missing poll deadlines waited on Rust. Duplicate poller IDs canceled both registrations. | [51931616440 and 51933959612](matching-polls.md) verified immediate InvalidArgument and cancellation of the latest registration while retaining worker-level shutdown. |
| Concurrent worker cancellation double-counted a poll already claimed for History. | [52528929803 and 52531244831](matching-cancel-arrival.md) verified one cancellation and zero on retry after unregistering at the match boundary. |
| Raw query replay exposed a physical SQL field without the namespace alias or type. | [52960936841 and 52963203968](matching-query-raw-alias.md) verified typed aliases on normal and fallback replies. |
| Eager dispatch reread changing backlog priorities within a grant. | [52539857772](matching-parity.md) verified one reading per physical queue per request in a component comparison. The live budget control did not force that race. |
| Nexus clamped signed operation budgets and used the wrong missing-reply error. | [51932032955 and 51944156415](matching-nexus.md) cover the original mismatch and subsequent pinned comparison. |

## Open incident — first receipt missing after scale-down

The failure matters even though the workflow eventually completed. The
following runs distinguish a failed transport attempt, a response deliberately
left unanswered and a response never observed by the SDK.

1. [52995676445](https://github.com/auenkr/temporal-rs/actions/runs/52995676445)
   retried a poll sent to a killed endpoint. The survivor delivered attempt
   one. [53009012722](https://github.com/auenkr/temporal-rs/actions/runs/53009012722)
   recorded one receipt each for 384 fresh SDK workflows. Only the unanswered
   controls received both starts 3 and 6.
2. [53012610144](https://github.com/auenkr/temporal-rs/actions/runs/53012610144)
   passed all 240 recovery timelines with overlapping submissions. In the
   Rust survivor and Go peer case, one later workflow had starts 3 and 6
   but only receipt 6. [53015926724](https://github.com/auenkr/temporal-rs/actions/runs/53015926724)
   passed with priority forwarding disabled. This control alone cannot
   identify the cause. See the [timing branch evidence](https://github.com/auenkr/temporal-rs/blob/1dff5acba/doc/memory/matching-partition-scale-dispatch.md).
3. [Diagnostic run 53019489737](https://github.com/auenkr/temporal-rs/actions/runs/53019489737)
   at `e0a7716d3` failed both strict checks for different reasons. The
   [diagnostic fixture](https://github.com/auenkr/temporal-rs/blob/e0a7716d3/evals/scripts/matching-scale-trace.py)
   delayed selected History replies by 300 ms **after** recording the start.
   It used a 100 ms ephemeral update interval and a two-second backlog age
   threshold with forwarding enabled. The Go control stopped before the
   crash when the approximate count reached 61 after a 48-row SQL snapshot.
   This does not establish 13 extra durable tasks.

The Rust survivor trace for opaque run `dbadf5976289f12d` and poll
`d5303ef1-ac82-4291-8052-d7a8edb6e7de` localizes the loss in the delayed
case. Times are UTC on the same Actions runner.

| Time | Observation |
| --- | --- |
| 18:59:38.989 | A sticky priority poll reached the normal queue. History recorded start 3 for schedule 2. |
| 18:59:38.995 | The History engine returned success to the instrumented handler, which held the reply. |
| 18:59:39.006 | The forwarder reported `retired=true`, `caller_done=false`, `task=false`. The target dropped the unfinished match. |
| 18:59:39.295–39.299 | History observed a canceled context on reply. Another poll for schedule 2 encountered TaskAlreadyStarted. |
| 18:59:48.993–49.005 | Timeout 4 led to schedule 5 and start 6. Frontend and the SDK received 6 and the completion succeeded. The original poll returned empty. |

This proves a cancellation sequence under injected delay on Rust. The
earlier uninstrumented incidents lack this internal trace. Pinned Go also
connects forwarder retirement to the poll context in `pri_matcher.go`.
Whether Go loses the response under the same conditions remains unknown.
The decisive missing evidence is a Go control reaching the same post-commit
window with the original backlog and receipt checks intact. Keep the
forwarding default and strict first-receipt requirement. No production
change is justified by the incomplete comparison.

## Other limits on a rollout decision

- The [SDK repoll study](matching-sdk-repoll.md) observed bursts on a
  retiring Go host as well as a corrected Rust loop. Membership convergence
  alone cannot prove that a cached connection delivers work. Track stale
  calls and actual delivery separately.
- [Handler telemetry](m4-matching-telemetry.md) and [event fields](m4-matching-event-fields.md)
  extend the earlier implementation inventory. Sampled counters, normalized
  fields and status classes were compared. [Live Prometheus scrapes](matching-poll-metrics.md)
  agree for workflow and activity dispatch, empty polls, invalid partition
  names and child-to-root delivery. Separate root and child processes matched
  Go/Go on both mixed pairings and Rust/Rust for forwarded dispatch, timeout,
  child cancellation and replacement delivery after fixing a missed root
  timeout counter. Graceful child replacement in both directions also
  matched on surviving root counters, waiter cleanup and delivery. Graceful
  root replacement passed with surviving child polls after verifying child
  connectivity to the new root. In 16 repeated handovers five early polls
  returned empty on preloaded queues, including two Go/Go controls. Each
  second poll delivered the original task without duplicate starts. In 12
  paired preloaded handovers all direct first polls delivered. Four forwarded
  polls through Go children returned empty despite visible root backlog. All
  four retries delivered once within 7 ms. With 24 persisted tasks and four
  concurrent pollers per handover, all 192 workflows completed once and all
  eight restarted roots reported zero backlog. Three handovers through Go
  children needed first-wave retries, including both Go-only controls.
  A separate PostgreSQL refill test verified all 116 receipts, preservation
  of new tasks during range deletion, zero physical rows and durable final
  acknowledgements after restart across all four pairings. The fair-store
  comparison verified another 116 workflows across three keys, contiguous
  deletion by pass and task ID, and durable fair acknowledgements. Unequal
  weights 1, 2 and 4 also matched pinned Go for 116 workflows, including
  refills that sorted ahead of older tasks with lower IDs. All four root
  transitions also restored three persisted fairness counters and matched
  Go pass allocation for existing keys and a fresh equal-weight control.
  At 101 keys the default map retained the promoted key and 99 tied keys.
  All 420 workflows completed once across the four root transitions. A
  separate instrumented run exercised 9–10 sketch growths and 3–4 shadow
  rotations per owner, with 420 real workflows and 9,175,040 additional
  counter calls. Frequent-key pass increments stayed within 0.025% of target.
  Abrupt process loss and
  complete OpenTelemetry export remain unverified by this check.
- [Cassandra configuration](matching-cassandra-config.md) documents separate
  write and response budgets and a mutual-TLS relay test. DNS-SNI proxy
  routing and hot certificate reload are unsupported there. This evidence
  does not cover end-to-end authenticated service traffic.
- The available runs do not establish sustained production load capacity,
  tail latency under churn, or simultaneous root and child failure. Preserve
  the distinction between transport retries, repeated starts on different
  schedules and duplicate delivery of a single schedule when evaluating
  future incidents.

### Cold-key delivery after graceful replacement, 2027-01-01

[Focused run 53080028700](https://github.com/auenkr/temporal-rs/actions/runs/53080028700)
passed two independent trials per root transition. Across 1,096 real workflows,
all returning probes arrived at 101 and fresh probes at 102–104, with 33–34
hot receipts outstanding. Exact delivery, SQL cleanup and restart checks passed.
The [cold-key experiment](matching-poll-metrics.md#cold-and-returning-keys-under-a-hot-backlog-2027-01-01)
covers finite backlog and one observed eviction victim. It leaves continuous
arrivals and abrupt sticky retirement open.

### Weighted eviction under replenishment, 2027-01-01

[Actions 53084577107](https://github.com/auenkr/temporal-rs/actions/runs/53084577107)
covered two distinct weighted victims across all four graceful transitions.
Both probes matched Go at positions 101 and 102 before replenishment ended.
All 1,288 workflows passed exact receipt, history, cleanup and restart checks.
The [replenishment experiment](matching-poll-metrics.md#distinct-weighted-victims-during-bounded-replenishment-2027-01-01)
adds one workflow per four receipts for 24 waves. Sustained overload and
abrupt sticky retirement remain unverified.

### Capped overload after graceful replacement, 2027-01-01

[Actions 53088782011](https://github.com/auenkr/temporal-rs/actions/runs/53088782011)
verified SQL-backed backlog growth from 117 to 141 in both weight orders
for each graceful pairing. Returning and fresh keys matched Go at receipt
positions 101 and 102 before the last 20 hot arrivals. All 2,056 workflows
passed exact delivery, cleanup and restart checks. The [overload test](matching-poll-metrics.md#bounded-overload-with-weighted-probes-2027-01-01)
uses 24 bounded waves and leaves indefinite overload and abrupt sticky
retirement unverified.

### Late arrivals queued across graceful replacement, 2027-01-01

[Actions 53093248264](https://github.com/auenkr/temporal-rs/actions/runs/53093248264)
verified both weight orders across all four transitions with 125 pending
workflows at handover. The returning and fresh probes matched Go at the
49th and 50th receipts after insertion. All 100 counters and pending rows
survived, and all 2,056 workflows passed delivery, cleanup and restart checks.
The [late arrival test](matching-poll-metrics.md#late-weighted-arrivals-across-a-queued-handover-2027-01-01)
pauses arrivals and polling during replacement. Continuous arrivals during
the swap and abrupt sticky retirement remain unverified.

### Continuous arrivals during sequential replacement

[Run 53148102216](https://github.com/auenkr/temporal-rs/actions/runs/53148102216)
closed the paused-arrivals gap above for the bounded private queue. See
[Matching live arrivals](matching-live-arrivals.md) for the signed expiry
fix, 176 additional arrivals and 2,232 verified workflow histories.
Polling during the handover and abrupt sticky retirement remain open.

### Activity expiry and response telemetry

[Run 53157530182](https://github.com/auenkr/temporal-rs/actions/runs/53157530182)
covered direct and queued activity timeouts, retry timing, durable ACKs
and cleanup across all four sequential owner transitions. The
[expiry comparison](matching-task-expiry.md) also checked sync-match
histograms and missing query and Nexus result counters. Workflow task
expiry and forwarded expiry remain separate coverage gaps.

### Normal workflow and forwarded activity expiry in the fair store

[Stock History 53161294660](https://github.com/auenkr/temporal-rs/actions/runs/53161294660)
verified a speculative workflow task timing out and rescheduling on a
normal queue, followed by delivery through a forwarded poll.
[Child routing 53165473369](https://github.com/auenkr/temporal-rs/actions/runs/53165473369)
verified forwarded activity expiry, live deliveries and fair ACK recovery.
Both passed all four graceful transitions. The [fixture notes](matching-workflow-expiry.md)
separate the client routing overlay from stock History and record one
earlier Go cleanup observation that did not recur. Neither test covers
abrupt sticky retirement.
