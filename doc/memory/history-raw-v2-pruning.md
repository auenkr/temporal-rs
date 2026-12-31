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
