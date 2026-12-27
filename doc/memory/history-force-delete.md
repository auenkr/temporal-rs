# ForceDeleteWorkflowExecution

`t3/history-force-delete` extends `c03df0e05`. Paired Actions `52039949583`
passed at `c8d670217e82e33d7e936e293062909ee5326470`. Use `history-delete.yml`,
`EVALS_SCENARIO=history_delete`, `config/matrix.yaml`, one iteration per fresh
PostgreSQL pair. Pinned Go `6f1263af4e13f70502187053004d4680d582e043`
versus Rust History alone, direct 127.0.0.1:7234, Go peers on both sides.

Broader CI `52039949180` passed on that same SHA: check job, default
PostgreSQL service-swap matrix and isolated Worker against all eight Go
Worker controls. Optional Matching coverage and acceptance jobs were skipped.

Unlike normal deletion, force deletion resolves an omitted run by archetype,
locks and evicts that run, reads persistence rather than cached state, deletes
the matching current pointer and mutable state, attempts each nonempty version
history branch, then deletes visibility synchronously. An explicit retry returns
success with one missing-state warning (including Go's doubled period); an
omitted-run retry returns NotFound. A branch failure is a warning, not license
to erase the whole tree. SQL visibility may be rewritten by a concurrent task.

The fixture warms GetMutableState and requires NotFound after deletion. It
removes a closed noncurrent run without losing its live successor, then deletes
the current running run. Checks cover executions, current_executions, visibility,
the decoded branch and all history_tree/history_node rows in these single-branch
trees. Deleting a same-ID concurrency limiter leaves the unrelated workflow's
current pointer, state, visibility and history readable and its rows intact.

`52038551411` caught leftover history. Diagnostic `52039390443` showed the
reused-ID successor already had two Rust branches before deletion versus one
in Go. SQL appends history before the current-pointer condition. Rust rebuilt
the run with a new branch on retry; Go's createAsCurrent retains the prepared
branch. The ordinary start retry now retains its original token. Both sides
showed one branch before and zero branches and nodes after in `52039949583`.
This does not repair existing orphans. No fault injection, reset/fork trees,
deleted namespace, other stores or Admin Frontend routing were tested.
