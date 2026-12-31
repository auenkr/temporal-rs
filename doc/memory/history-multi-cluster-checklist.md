# Multi-cluster History migration checklist

Evidence reviewed through `eb58b6b91` against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. This is a review of existing
notes. The linked runs cover different commits and configurations. A check
marks a demonstrated scenario only. Priorities below are recommendations
for replacing History in a live global namespace.

## P0 — Ownership, replay and production dependencies

Use the [offline reader check](history-reader-readiness.md) for each
destination. The paired comparison verified missing and established
readers. A live cutover still needs independent per-shard boundaries
and a [known-run continuity comparison](history-reader-readiness.md#known-run-continuity-before-reader-setup).
Both Go and Rust sources demonstrated missing pre-promotion histories
despite a caught-up reader. [Staged Admin import](history-reader-readiness.md#isolated-backfill-and-repeat-import)
restored the known open and terminated runs in all four History pairings
and preserved the checked rows on a second pass. Coverage depends on a
complete run inventory.

| Verified coverage | Remaining work before relying on it |
| --- | --- |
| [x] [Native HistoryV2](history-native-stream.md) and [post-ACK restart](history-stream-postack.md) cover established readers, source and receiver replacement, lost ACKs and cold readback. | [ ] Confirm each source shard has a durable reader for its destination before cutover. With no queue or reader, both implementations can start at the shard end. Establish a backfill path for earlier tasks. See [failback epochs](m3-failback-epoch.md). |
| [x] [Continue-As-New across processes](history-activity-lag-promotion.md#continue-as-new-across-history-processes) passed Go → Go, Rust → Rust and both swaps in [53002535478](https://github.com/auenkr/temporal-rs/actions/runs/53002535478). A blocked PostgreSQL commit survived SIGKILL, the replacement waited and both histories converged. | [ ] **Next ownership check** — keep both History processes alive through contention. Prove the old owner loses write authority after the range advances. Check no premature ACK, no changed predecessor or successor-start rows, one current pointer and zero deadlocks. A surviving database backend does not demonstrate two live service processes. |
| [x] [Activity promotion](history-activity-lag-promotion.md) covers stale tokens, delayed heartbeats, interrupted writes and recovery. [Timer promotion](history-pending-timer-promotion.md) demonstrates shared-storage deduplication. | [ ] Verify downstream ownership fencing for real side effects. Two worker calls can yield one keyed effect while the former owner still wins the key. Check the owner version at the destination. |
| [x] [Worker registration](worker-migration-registry.md) covers nine migration workflows under explicit opt-in. [Cross-language catchup](worker-migration-catchup-cross.md) uses loopback progress. [Target refresh](worker-migration-target-refresh.md) uses disabled targets. | [ ] For automated namespace migration, supply live classic and sharded providers, connected target metadata and real replication progress. Verify queue registrations, handover and recovery with actual services. Keep the isolated registry off shared queues. [Handover](worker-migration-handover.md) used mocks. |

## P1 — Delivery paths and guarded recovery

- [x] [Tiered replication](history-tiered-replication-ack.md) covers independent HIGH and LOW progress, pause/resume, sender swaps, duplicate ACKs and forced LOW snapshots including mapped shard pairs. A sibling can advance its scan without receiving a payload.
- [ ] Keep namespace isolation guarded. Capability advertisement alone is safe. Nonempty member ACKs need durable member cursors, routing and retirement semantics. An omitted member cannot authorize cleanup. Check production write throttling, lane rate limits and lag with the intended shard topology. Some split ACKs were synthetic.
- [x] [Closed updates](history-state-closed-updates.md) cover up to four IDs, distributed tasks, interruptions, three-run chains and automatic LOW retry after a receiver crash. [Accepted update failback](history-accepted-update-failover.md) separately covers delayed reverse replay and receiver loss.
- [ ] Verify omitted-run lookup, longer update chains, retry and cron successors with updates, reset admissions and callback or Nexus evidence. Do not infer these from [direct reapplication](history-reapply-remote-updates.md).
- [x] Closed snapshots preserve [outgoing signal UUIDs](history-state-outgoing-signals.md), [activity progress](history-state-pending-activities.md), [mixed timers and pending work](history-state-pending-timers.md) and [single-child policy state](history-state-pending-children.md). Standby task audits check for unintended execution.
- [ ] Retain guards for unflushed buffers, multiple pending children, unsupported mixed update snapshots and conflicting ancestry. [Open snapshots](history-state-open.md) are rejected by both implementations. Live event delivery uses a separate path. Check [running-owner](history-state-running.md) and [commit-race](history-state-commit.md) limits before extending recovery.
- [x] [Legacy DLQ recovery](m11-history-dlq-recovery.md) covers interrupted merge after apply and before deletion. [Polling delivery](history-replication-poll.md) is harness-driven.
- [ ] Validate operational repair separately for the v2 queue DLQ. For [legacy merge](m11-history-legacy-dlq.md), bound the inclusive end because deletion can extend past the returned page and ACK persistence is best effort.

## P2 — Differences to track during rollout

| Observation | Compatibility check |
| --- | --- |
| [Deferred PostgreSQL commit](history-activity-lag-promotion.md#eviction-during-deferred-commit) can finish under Rust's shared range lock while Go cancels its implicit insert. | Compare durable ownership and exact histories after replay. Distinguish the commit trigger from the later process-crash fixture. Other databases and network partitions remain unverified here. |
| [Terminal-first updates](history-state-closed-updates.md#terminal-first-recovery-during-a-middle-history-outage) require a middle-link proof read on Rust. Go installs the terminal snapshot immediately. | Allow retryable Unavailable for the missing proof, keep malformed ancestry rejected and verify one publication after recovery. |
| [Blocked apply](history-activity-lag-promotion.md#blocked-syncactivity-and-reconnect) can yield a lower Rust watermark than Go's first pending ID. | Neither may cover uncommitted work. Compare exclusive progress against each source task, then require a covering ACK after commit. |
| [Standalone CHASM replay](history-standalone-reconnect.md) can use a Rust snapshot where Go sends verification or a mutation after cache pressure. [Outbound mutations](history-standalone-outbound.md) are supported with a proven base. | Check transition ancestry, exact persisted nodes and unchanged record versions on duplicate delivery. Keep eventless activity evidence separate from general workflow transition recovery. |

For a rollout decision, record the exact service mix, sender and receiver,
shard counts, persistence backend, transition-history mode and whether
the run used native streams, a relay, direct RPCs or mock progress.
Use local reads with redirection disabled so a remote success cannot hide
a missing standby execution.
