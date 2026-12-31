# RawHistoryV2 replay after removing a version history

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 resolves bounds from
the saved snapshot and validates the request before reading. In
`common/persistence/history_manager.go`, branch decoding precedes storage
cursor decoding. `RefreshBranchTokenAfterRead` in `service/history/api/token.go`
can replace metadata for a matching identity. If no identity matches, Go
logs the mismatch and keeps the original read result, including its error.

The disposable PostgreSQL eval removes one entry from `VersionHistories`
by comparing the old execution bytes before updating. It leaves the tree
and nodes intact, restarts History and replays both saved cursors. The
retained branch must return events 3 through 5 with the original snapshot,
even with stale branch metadata. When retaining the fork its live index
moves from 1 to 0. Restore both entries and restart before the next switch.

Go can still serve the removed sibling. Rust deliberately rejects that
identity with InvalidArgument because a caller-supplied snapshot cannot
prove ownership. A malformed branch inside a valid continuation previously
received that same generic rejection. Return the Go branch decoding error
for invalid wire bytes even when the persistence cursor is also malformed.
Negative start and mismatched normalized bounds still take precedence.

This covers pruning from mutable state only. It does not test physical node
deletion, absent executions, or pruning during a single RPC.

[Focused run 53046651260](https://github.com/auenkr/temporal-rs/actions/runs/53046651260)
passed at `e46afbeb1`, including rustfmt and gofmt. The Go control retained
root then fork. The mixed lane retained root on Rust and the reindexed fork
on Go. Rust fork refresh with both entries present remains covered by the
explicit fork handoff. Rust did not receive a reindexed fork in this run.

## Matched fixtures and physical deletion

[Focused run 53047643626](https://github.com/auenkr/temporal-rs/actions/runs/53047643626)
passed at `cb9306f3c`. This extends the earlier coverage to both receivers
on the same saved cursors, including Rust with the fork moved to live
index 0. Six Go control checks and twelve mixed checks passed. For each
retained identity the mixed lane cold-starts Go then Rust against each
storage state before changing the fixture. The log's deleted tail -1 means
both rows exist, 0 means root node 4 is absent, and 1 means fork node 4
is absent. Each deletion matches tree, branch, node and expected blob in
the guarded Actions PostgreSQL database. Restore the complete returned
row including transaction IDs before testing the other deletion.

Both receivers returned event 3 and then events 4–5 on the retained branch
with exact and stale cursors whenever its suffix existed. Losing the
sibling suffix had no effect. Losing the retained suffix ended the stream
after event 3 with no fallback to the sibling. Saved version histories,
persisted batch bytes, terminal exhaustion and error ordering all passed.
Go replay of the removed identity likewise ended after 3 if its own suffix
was missing, otherwise after 5. Rust consistently rejected that identity
before returning any data. No safe runtime correction was indicated.
The shared prefix, history_tree rows and execution remained present.
