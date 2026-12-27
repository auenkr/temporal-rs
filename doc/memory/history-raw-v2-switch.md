# RawHistoryV2 cursor across current-branch changes

Actions run 52067274967, job 160993699610, passed at `efbb416c`. The Go control verified both transitions first. Rust then received a branch-0 token with branch 1 current, and Go received a branch-1 token with branch 0 current. Both reported fresh events 1–5 and saved events 3–5 exactly once. No new Rust change was needed beyond `21bc1b44`.

Pinned Go reads the continuation's VersionHistories on resume. `RefreshBranchTokenAfterRead` leaves the chosen branch alone when its token still exists anywhere in the execution's histories. A change of current index must therefore affect a new unbounded read, not a saved one.

The disposable fork fixture saves the first batch `[1,2]` and its opaque cursor. A guarded compare-and-swap changes only the execution's current version-history index, then History is replaced to evict cached state. On the receiver, first prove a fresh default query returns the other branch and all five events. Next resume the old token with default bounds: require exactly `[3,4,5]`, comparing node bytes (including the divergent final batch), every event ID, branch, continuation snapshot, progress and termination. Repeat in reverse, restoring index zero. Go-only runs before mixed Go → Rust and Rust → Go.

This tests a persisted current-index switch on a closed execution with both branches retained. It does not simulate replication conflict resolution, pruning or metadata replacement.
