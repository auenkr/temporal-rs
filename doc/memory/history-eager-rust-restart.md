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
Actions verification pending.
