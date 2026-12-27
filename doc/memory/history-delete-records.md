# Direct History deletion controls

`t3/history-delete-records` from `984748389`, pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Actions `52036506367` passed at
`c0a168e29624db8638d16004b29ac81057596e0d` (including scheduler); the earlier
limiter comparison `52035998407` also passed. On the identical Rust tree at
`bd7d414e1`, CI `52036226408` passed formatting, Clippy, build and Rust tests.

Run `history-delete.yml` with `EVALS_SCENARIO=history_delete`. This is an
isolated destructive scenario, not part of `All` or the handoff workload.
Two fresh PostgreSQL database pairs run all-Go then only Rust History with
Go Frontend, Matching and Worker. Each direct History invocation checks its
peer is 127.0.0.1:7234 and logs method, status and message. The workflow
checks four distinct PIDs and executable paths. The matrix config shortens
the transfer checkpoint interval for close-before-delete dependencies.

- `DeleteWorkflowVisibilityRecord` goes straight to the shared visibility
  manager, not a shard. Use max signed task ID, non-retention, and no close
  time at or before epoch. Missing namespace or execution is InvalidArgument.
  Nil, epoch and positive timestamp retries leave the visibility row absent,
  both primary rows present and GetMutableState readable. Like Go SQL, this
  is best effort: a concurrent visibility writer can restore a record.
- `DeleteExecution` is not `DeleteWorkflowExecution`. Pinned Go's namespace
  worker uses the latter for ordinary workflows. The former goes through
  CHASM. Running workflow roots reject termination with Internal, `workflow
  root Terminate should not be called`. A closed workflow queues a transfer
  delete and eventually loses its execution, current pointer and visibility.
  Retrying after removal gives typed NotFound. Missing/invalid namespace,
  missing execution and malformed run IDs have distinct InvalidArgument text.
- A running committed limiter and then a scheduler sentinel reuse the live
  control workflow's business ID. Each uses an omitted run ID to resolve its
  own archetype pointer. PostgreSQL counts (typed pointer, all runs for ID)
  change from (1,2) to (0,1); the original workflow run, current pointer and
  visibility survive. Both retry messages identify the correct archetype.

No coverage claim for standby/global replication, Elasticsearch, Cassandra,
MySQL, standalone Nexus termination, activity roots or concurrent ID reuse.
Unknown running roots fail explicitly. Zero archetype is rejected rather than
assuming an ordinary workflow; that malformed case was not exercised on Go.
Preserve the HistoryHandler visibility manager field and constructor binding
when integrating other History work. No Frontend or Go submodule edits.
