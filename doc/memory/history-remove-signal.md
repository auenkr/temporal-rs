# RemoveSignalMutableState: direct History and durable deduplication

The reset-cut checks inspect signal rows, but do not invoke this RPC. Pinned
Go defaults `history.enableCHASMSignalBacklinks` to false. In that mode
removal deletes a request ID, not the signal event or cumulative count.
With CHASM signal backlinks enabled Go intentionally ignores deletion; that
opt-in mode is outside this comparison.

The scoped `history_remove_signal` fixture leaves schedule 2 unpolled,
sends A/B/A, checks empty namespace and absent run errors, removes an
unknown ID then A twice. SQL `signals_requested_sets`, direct database
mutable state and full event history must agree. A fresh Go owner must
retain B and accept only one more A from B/A/A. After termination a fresh
original implementation must reject removal with the closed-run NotFound.
The baseline uses Go replacements throughout. Direct peers are traced on
7234; no replication, shared workflow or production changes.

Standalone Actions job `History remove signal mutable state`, artifact
`history-remove-signal`. Runtime confirmation pending. Based on cb615ca3,
which includes both selector fixes without the combined retest workflow.
