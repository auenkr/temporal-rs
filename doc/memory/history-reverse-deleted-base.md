# Reverse History after deleting the reset base

The reset case at f64c09bfd kept both executions. Use a separate reset
fixture for deletion so the original two-run checks still execute.
Only the disposable Actions PostgreSQL cluster is in scope.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 protects referenced
ancestor ranges in DeleteHistoryBranch in common/persistence/history_manager.go.
ForceDeleteWorkflowExecution targets the terminated original by explicit ID.
Require no warnings, no original execution row, one tree entry and exactly
three node starts across the tree. Nodes 1 and 3 contain the shared events
1–3 and node 4 holds the reset suffix. The old suffix must be gone.

The default branch validation in service/history/api/token.go loads mutable
state for the cursor run. Save old cursors at bounds 4 and 3. The second
one only needs retained events but still belongs to the deleted run.
After a cold handover require the same NotFound code and message as a fresh
explicit original lookup, both with and without an explicit original ID.
Specifying the reset ID with the old cursor must fail earlier with the run
mismatch InvalidArgument. Resume the surviving cursor at [3] then [2,1],
replay it at a larger limit, and compare explicit and current fresh reads
against the full forward history captured before deletion.

[Actions run 53037019190](https://github.com/auenkr/temporal-rs/actions/runs/53037019190)
passed at dd865d2df. Both Go controls, Rust → Go and Go → Rust logged
old=NotFound shared=3 replay=ok. No runtime change was needed. This covers
synchronous force deletion and cold takeover with default validation.
