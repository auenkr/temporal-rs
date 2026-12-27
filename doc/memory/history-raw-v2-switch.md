# RawHistoryV2 cursor across current-branch changes

Pinned Go reads the continuation's VersionHistories on resume. `RefreshBranchTokenAfterRead` leaves the chosen branch alone when its token still exists anywhere in the execution's histories. A change of current index must therefore affect a new unbounded read, not a saved one.

The disposable fork fixture saves the first batch `[1,2]` and its opaque cursor. A guarded compare-and-swap changes only the execution's current version-history index, then History is replaced to evict cached state. On the receiver, first prove a fresh default query returns the other branch and all five events. Next resume the old token with default bounds: require exactly `[3,4,5]`, comparing node bytes (including the divergent final batch), every event ID, branch, continuation snapshot, progress and termination. Repeat in reverse, restoring index zero. Go-only runs before mixed Go → Rust and Rust → Go.

This tests a persisted current-index switch on a closed execution with both branches retained. It does not simulate replication conflict resolution, pruning or metadata replacement.
