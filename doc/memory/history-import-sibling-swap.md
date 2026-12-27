# Staged sibling import across sequential History owners

Base `8e12fb2f8`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
`FindLCAVersionHistoryItemAndIndex` in `go/common/persistence/versionhistory/version_histories.go`
breaks equal event-ID ties by shorter version history. With the root ending
at (4,1) and the first fork [(3,1),(5,11)], incoming [(3,1),(5,21)] shares
event 3 with both. The shorter root should supply the second fork, not the
active v11 child. This is a source expectation pending paired results.

A stages through 3; B extends through 4; A replaces 4–5 at v11. B replays
that suffix and replaces 4–5 at v21. Require three distinct branches with
both children referencing the same root range [1,4). A restarts and replays
v21 without applying events or changing histories, then commits. Seven
physical nodes must survive publication from zero executions to one. B
restarts and reads the root and both children, including exact raw batches,
tokens, node IDs and SQL next/write versions 6/21/21. All four owner pairs
use direct History calls and Go peers. No concurrent writers or published
execution divergence are exercised.
