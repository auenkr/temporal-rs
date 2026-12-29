# Archived workflow event tokens after Frontend replacement

[Job 162502343971](https://github.com/auenkr/temporal-rs/actions/runs/52524597535/job/162502343971)
passed at `87cf9c4f8ef2507f0ba5ba106710475c28b1a1ca`.
[Artifact 18146811390](https://github.com/auenkr/temporal-rs/actions/runs/52524597535/artifacts/18146811390)
is temporal-sdk-archive-history with seven-day retention and SHA-256
`d64d21e8180cd9ac61cc4dd7c6369bf1f99dfd5ce77a7421fb5593fe59e66ae7`.
On `65150bd65` pick `99a40f96f` and this note. Skip the push trigger
and removal. Manual transfer_history enables Frontend replacement.
The [visibility cursor](sdk-archive-cursor.md) option was off here.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 passes the public
GetWorkflowExecutionHistory cursor through getArchivedHistory to filestore.
The provider advances by whole batches and stores the close failover
version and next batch index. A requested size of one can return several
events. Previous two-reader checks started independent traversals.

Both Go → Rust and Rust → Go passed with each of Go and Rust History.
Matching and the system Worker stayed Go. Each of gggg, rggg, grgg and
rrgg completed two SDK workflows. After retention the original Frontend
returned archived pages of 2, 1 and 2 events. The SDK saved the opaque
first token per run. Before replacement SQL verified zero matching rows
in executions, current_executions and executions_visibility.

On a new connection the opposite Frontend accepted the exact saved bytes
for the same namespace, workflow and run. It returned 1 then 2 events
and no further token. Every page indicated archived=true. Joining the
original first page with the resumed suffix reproduced all five live
events for all eight runs. Independent full reads on each Frontend also
matched live history. Archived visibility, process continuity and final
SQL checks passed. Fourteen mutations per arm were rejected, including
changes to the saved bytes, run, input token, archived flag and joined
event sequence.

Coverage is limited to short completed workflows on disposable local
filestore. This transfers the first token only. Later tokens were followed
by the same reader that issued them. No production changes.
