# Bulk activity control comparison

One isolated `bulk` Actions comparison on M2 `3a4f423d`, Go first then only Rust History with Go peers. Both workflows use two matching activities and an unrelated sibling, all waiting for attempt two. Assertions use IDs rather than iteration order. A conflicting type pause must return FailedPrecondition; a missing type must return NotFound. Compare public Describe and stored ActivityInfo after each rejection. Preserve one workflow there for Go takeover.

On the second workflow, reuse the seed request ID for the type pause. Require the seed and unrelated sibling to remain unchanged, then repeat and compare every stored activity. UnpauseAll with ResetAttempts must yield attempts 1,1,2 without touching the unrelated activity. ResetActivity.MatchAll must yield 1,1,1 and advance all three stamps once. Recheck both workflows after Go takeover. Seven normalized observations per side plus runner provenance and comparison artifacts.

This tests observable rollback, not which activity was visited first. Live started reset is excluded. Submission only; no result claimed until the Actions run is confirmed.
