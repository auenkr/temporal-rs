# ReplicateEventsV2 on a local-only cluster

Prior evidence covers live poll delivery (52044497341, history-replication-poll.md),
passive retries and siblings (51761408439, history.md), and Go reapply
(51804587741, m6-mixed-reapply.md). None establishes disabled-cluster precedence.
Pinned Go 6f1263af calls ValidateReplicationConfig before namespace validation
or routing. Rust's generic workflow handler previously checked namespace and
execution first. The new guard applies only to this RPC, not passive processing.

The branch-scoped history_replicate_v2_disabled pair runs Go first, then Rust
History with Go peers. Empty, namespace-only, corrupt and real event batches
must return the exact typed Unavailable. Check SQL execution version, next ID
and execution info after each rejection and full history at the end. This does
not test enabled-cluster delivery or assert that unrelated tables never change.
Actions evidence pending; artifact history-replicate-v2-disabled.
