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

## Second batch-aligned fork across sequential owners

Base `678525f9f`, fixture `4678b5983`. [Baseline 52144618464](https://github.com/auenkr/temporal-rs/actions/runs/52144618464)
showed pinned Go `6f1263af4e13f70502187053004d4680d582e043` creating the
second fork at event 5 and accepting an unchanged replay. Its explicit cold
read through (5,11) returned a page token even with page size 100. The first
fixture stopped on that page. Follow NextPageToken across ancestor ranges.
Rust failed creation with Unimplemented `divergent import continuation` and
rejected replay of Go's three-history token with InvalidArgument `Invalid import token.`

[Actions 52146265029](https://github.com/auenkr/temporal-rs/actions/runs/52146265029)
at `f6ad776c9ae3703bc2784f8cca36124232babb0f` passed Go→Go 161246508102,
Go→Rust 161246508131, Rust→Go 161246507674 and Rust→Rust 161246508208,
including the existing import suite and formatting checks. Only History varied.

Enable NESTED_IMPORT alongside the divergent, mixed and interrupted flags.
A stages through event 3, B extends to 4 at v1, A forks at 4 and closes at 5
at v11. B replays and replaces only event 5 at v21. A restarts, replays v21
with EventsApplied=false and identical histories, then commits. Six physical
nodes and zero executions before commit become six nodes and one execution.
B restarts and reads the exact batches and branch tokens for the root [(4,1)],
parent [(3,1),(5,11)] and current [(3,1),(4,11),(5,21)]. SQL confirms next
ID 6 and both execution and current write versions 21.

Rust checks the linear chain against the current branch's ancestor ranges,
parent IDs, common prefixes and fork points. A second fork must start within
the current parent's own suffix. Scope is a fresh unpublished import, two
successive batch-aligned forks, synthetic versions and sequential direct
History calls. Sibling forks, deeper trees and concurrent writers remain out
of scope.
