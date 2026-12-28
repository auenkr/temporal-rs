# Autonomous local namespace mutation recovery

Separate delta after `f77339109` on `wip/m2-trigger-namespace-mutation`: take `8879f44a3`, `4de1f7770` and the manual-only restoration/evidence commit together. No change to the frozen tree. Keep both the active transfer and background timer arms and the metadata manager on WorkflowApi. This is the same CHASM TriggerNamespaceMutation RPC, not an additional HistoryService method.

The initial pending root and apply_local transfer are persisted together. The RPC releases its leases while waiting. The executor checks system namespace, archetype, run, status and pending generation before writing. Unresolved attempts record failure, first/last attempt times and a new generation with a durable timer. Delay starts at one second and doubles up to five minutes, bounded by the configured local retry expiration. Success retains retry history and clears the logical task. The active queue, not RPC replay, drives recovery.

## Isolated verification

Actions `52229939252` job `161515232094`, artifact `18024960882`, at `4de1f7770dce77bd2e9b985d5909b3bd0491454f`. Pinned Go `6f1263af4e13f70502187053004d4680d582e043`, Go peers, two separate disposable PostgreSQL databases. Formatting, both builds and exact 24-line comparisons passed. Earlier `52229038785` passed create recovery but failed formatting; it is not the acceptance run.

- All 16 original invalid requests and four successful zero-peer modes with replay remained gated per starting owner.
- Create and update each passed Go → Go, Rust → Rust, Go → Rust and Rust → Go. Two overlapping identical trigger calls encountered a test-only insert conflict without an existing row or a rejected update on one generated namespace. Each case persisted one root with attempt count 2 and one matching generation timer at the rounded retry deadline. History was killed, the pending bytes matched and the metadata counter had not advanced.
- The fault was removed while stopped. After verified replacement with unchanged peer PIDs, SQL alone observed Committed and the expected namespace before another trigger. The original attempt count, timestamps and last failure survived. The metadata counter advanced once. Replaying the identical trigger then returned empty success without changing the root data or counter.

No peer fan-out or visibility indexing. No scan/backfill for pending roots written without any task by the earlier prototype. These checks do not establish every CAS fencing or ambiguous-write outcome, retry expiration behavior, simultaneous commit and crash, or stale task injection. The isolated fault is not a real storage outage. Use only the guarded Actions fixture, never shared metadata.
