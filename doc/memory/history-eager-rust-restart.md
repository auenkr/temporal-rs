# Rust to Rust workflow eager controls

Combined base `7058ee0a6` exercised Go→Go, Rust→Go and Go→Rust only.
The isolated `rust_restart_only` input runs `eagerOwnerSwap` unchanged
once per selector, with Rust on both sides of a hard History crash. The
new PID must run the Rust binary; pinned Go peer PIDs must not change.
Each job requires one exact Rust→Rust marker and no Go control trace.
Default paired execution retains its comparison and nine marker checks.

The controls cover original-token completion, persisted heartbeat followed
by cancellation, and checkpointed heartbeat timeout retry. The earlier
paired results are separate evidence, not a same-revision comparison.

Actions `52181686036` passed at `6e8859e02790bf0bc1ac661632ee6374ca094bef`.
Each job verified exactly one Rust→Rust marker and no Go control trace.

| Selector | Job | Artifact ID | Verified result |
| --- | --- | --- | --- |
| `history_eager_owner` | `161360421718` | `18005780099` | Original token completed attempt one; duplicate NotFound; final backlog zero |
| `history_eager_heartbeat_cancel` | `161360421452` | `18004349708` | Checkpoint recovered; cancel flags false/false/true; one cancellation; duplicate NotFound; final backlog zero |
| `history_eager_heartbeat_retry` | `161360421708` | `18004577448` | Checkpoint on attempt two after heartbeat timeout; stale and duplicate NotFound; one terminal completion |

M2: pick `6e8859e02` after `7058ee0a6` or equivalent combined fixtures,
then this evidence note. Keep the restart-only input opt-in for manual runs.
The nine checks in `52179871853` were not repeated. No production change,
mixed-grant coverage or strict PEERS credit.
