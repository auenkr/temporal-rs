# Staged sibling import across sequential History owners

Base `8e12fb2f8`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
`FindLCAVersionHistoryItemAndIndex` in `go/common/persistence/versionhistory/version_histories.go`
breaks equal event-ID ties by shorter version history. With the root ending
at (4,1) and the first fork [(3,1),(5,11)], incoming [(3,1),(5,21)] shares
event 3 with both. The shorter root should supply the second fork, not the
active v11 child. The pinned Go control confirmed this layout.

A stages through 3; B extends through 4; A replaces 4–5 at v11. B replays
that suffix and replaces 4–5 at v21. Require three distinct branches with
both children referencing the same root range [1,4). A restarts and replays
v21 without applying events or changing histories, then commits. Seven
physical nodes must survive publication from zero executions to one. B
restarts and reads the root and both children, including exact raw batches,
tokens, node IDs and SQL next/write versions 6/21/21. All four owner pairs
use direct History calls and Go peers. No concurrent writers or published
execution divergence are exercised.

Baseline `f0bae2368`, Actions `52152580503`: Go→Go passed (`161266722249`).
Rust→Rust (`161266721858`) and Go→Rust (`161266722310`) failed at line 536
with `Unimplemented: divergent import continuation`. Rust→Go (`161266722658`)
failed on replay at line 563 with `InvalidArgument: Invalid import token`.
The former required the current branch for a staged fork; the latter assumed
every child descended from the immediately preceding branch. The candidate
uses the selected parent for forks and recomputes it from earlier histories
for each staged child, checking distinct IDs, physical ranges and version
prefixes. Ordinary continuation still requires the current branch. The
three-history bound is unchanged.

Actions `52156113676` at `ffd996971` failed during compilation (E0507),
not during a comparison. `0af2e9841` clones the branch ID for the uniqueness
set instead of moving it through `Stored<HistoryBranch>`. No assertions changed.
Corrected Actions `52157046753` at `0af2e9841` passed all four sequential
owner pairs: Go→Go `161281024674`, Rust→Go `161281024885`, Go→Rust
`161281024910`, Rust→Rust `161281025035`. This verifies the staged sibling
layout, idempotent replay, publication and cold reads described above.

On the nested-fork base `8e12fb2f8` or equivalent, pick `f0bae2368`
(fixture and initial note), `d2ef26daa` (parent selection and validation),
`ffd996971` (baseline note), then `0af2e9841` (required ownership fix).
For production alone take `d2ef26daa` and `0af2e9841` together.

## M2 integration

On 2d01c22c7 the mixed, divergent and nested prerequisites were absent.
Integrated the staged ancestry changes from dd9e3bd7b through d64523b3d,
including the Stored ownership correction. The only Rust import difference
from the verified source is M2's current-owner recheck under the target
lease. The combined fixture returns decoded histories from acceptStage
and keeps the overlap races on their original non-mixed path. The four
new selectors use the existing import workflow. No redispatch was made.
The source results do not verify this merged revision, concurrent fork
creation, or divergence against an already published run.
