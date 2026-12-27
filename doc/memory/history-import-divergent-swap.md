# Divergent staged import after sequential History swaps

Base `0a5b3426e`; fixture `d9cca715`, Rust `77124d417`. Actions run
`52139866521` passed pinned Go/Go (job `161226043587`). Rust failed at
fork creation (`Unimplemented: divergent import continuation`) or replay of
Go's fork (`InvalidArgument: Invalid import token.`). Run `52141762850`
passed Go/Go, Go/Rust, Rust/Go and Rust/Rust, including existing import
controls, gofmt and rustfmt. Frontend, Worker and Matching stayed Go.

With `DIVERGENT_IMPORT`, `MIXED_IMPORT` and `INTERRUPTED_IMPORT` enabled,
matrix owner A stages through event 3. B extends through 4 at version 1.
A replaces 4 and closes at 5 with version 11. B replays that suffix as a
no-op with identical version histories and commits. A restarts and reads
both branches. The final fixture log labels the fork handoff B -> A, not
the original matrix order. The root ends at (4,1); current index 1 has
[(3,1),(5,11)]. Five physical nodes precede publication, then one execution
and five nodes remain. Default raw reads match all four expected batches;
explicit end (4,1) recovers the old signal. SQL next ID and execution/current
last-write versions are 6/11/11.

Rust reuses prefix rebuild for a fresh single-root staged import and checks
the two-branch token's tree, parent, ancestor range and common prefix.
This covers one batch-aligned fork before publication, not nested forks,
concurrent writers, routing or arbitrary existing-execution divergence.
