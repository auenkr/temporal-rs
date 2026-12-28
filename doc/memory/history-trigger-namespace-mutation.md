# TriggerNamespaceMutation: local History route

Source audit `59991c67d` found an absent History service, outside the 79 HistoryService RPCs. The namespace replication worker branch `cbff36580` contains the Frontend caller, not this History implementation. This branch adds one method only: `temporal.server.chasm.lib.namespacereplication.proto.v1.NamespaceReplicationService/TriggerNamespaceMutation`. It does not implement WorkerService.RecordHeartbeat or add to the 79-method inventory.

On `be268a7e4`, use the complete delta through the notes tip of `wip/m2-trigger-namespace-mutation` (including both formatting/build corrections and removal of the verification push trigger). Keep other registrations when combining changes in services/history.rs and handler.rs. No proto generation changes: the server trait already exists. History routes by system namespace ID and business ID, using the shard, cache and current execution locks shared with the limiter, with a distinct CHASM archetype. It persists a pending root, performs the local operation and records the resolved outcome. Same-business identical requests use the existing component.

## Isolated evidence

Actions `52227184321`, job `161506417967`, artifact `18022407782`, revision `b2f9c4849d20a71895129ed001c0e36f8dd064e4`. Pinned Go `6f1263af4e13f70502187053004d4680d582e043` and Rust-only History with Go peers, separate disposable PostgreSQL databases, unique test namespace ID and name. The two earlier attempts stopped during harness formatting/build, not RPC comparisons. The passing job checked Go and Rust formatting, built both servers and the harness, verified PID/executable reports and compared 20 normalized probe lines per owner.

- Sixteen nil-response InvalidArgument cases matched full gRPC statuses, including flag precedence, routing IDs, nested detail fields, ID mismatch and operation.
- Empty successful response and identical replay for shadow create, authoritative create, replicate-only update and authoritative update, all with zero peers. Expected global metadata counter deltas 0, 1, 0, 1. Checked namespace protobuf, system-owned current CHASM root, original mutation, Completed status, resolved timestamp and SkippedShadow or Committed outcome. Root data bytes remained unchanged across each replay.
- Manual caller: `history-namespace-mutation.yml`. The harness requires Actions, loopback PostgreSQL and the per-implementation disposable database name. Never point it at shared metadata.

## Remaining gaps at f77339109

The follow-up in `history-namespace-mutation-recovery.md` supersedes the synchronous local apply and caller-driven retry limitations for newly queued local-only mutations.

This is **local-only**, not complete multi-cell transport parity. Nonempty peer_cells returns Unimplemented before persistence; no peer apply, backoff or removed-peer delivery. The local operation runs in the RPC, not a durable CHASM queue executor. A crash or unresolved metadata error after pending persistence requires caller replay. There is no autonomous retry budget, terminal failure/indeterminate recording, visibility child/index or lifecycle publication. Failed writes use a limited readback comparison, not Go's complete reconciliation. Do not enable authoritative multi-cell transport on this evidence. Unverified: malformed shadow bytes, stale CAS, conflicting business IDs, concurrent calls, restart/cross-owner replay and observer visibility. No frozen candidate or main update.
