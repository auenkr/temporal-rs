# M8: namespace replication consumer and executor

Rolling handoff. Codex M5 inherits this work if M8 stops.

- Branch: `t3/claude-m8-namespace-replication-worker`, base `a80f8b3e` (main).
- The branch is not `worker/**`, so CI and `lock.yml` must be dispatched with `gh workflow run <file> --ref <branch>`.

## Status

| Part | State |
| --- | --- |
| Go behaviour and Rust interfaces read | done |
| Task executor and DLQ merge, `temporal-namespace-store/src/replication.rs` | written, not compiled yet |
| Consumer, `temporal-worker/src/replicator.rs` | written, not compiled yet |
| Opt-in wiring, `temporal-server/src/services/worker.rs` | written, not compiled yet |
| Admin `MergeDLQMessages`, Namespace type | written, not compiled yet |
| Go/Rust comparison and live two-cluster eval | not started |

No Actions runs yet.

## Boundaries

- M6 owns HistoryV2 streams, M3 Worker registration, M5 `evals/cmd/evals/global_restore.go` and `namespace-smoke.yml`.
- The live eval will call `restoreCluster`, `launch`, `stopRestoreServer`, `close`, `ready`, `waitState` and
  `awaitRestore` without changing them. M5 confirmed that their signatures are stable and that they will not
  touch `merge_dlq_messages`.

## Go behaviour that is easy to miss

- Admission runs before the operation is checked. A name that belongs to another ID is an InvalidArgument
  collision; a local namespace of the same name and ID is not admitted; an unknown one is admitted only if the
  task's clusters contain the current cluster.
- An update reads the notification version before the namespace, and falls back to create if it is missing.
- `config_version` guards info, config and clusters; `failover_version` guards the active cluster, state and
  failover history. Neither newer: no write.
- An update replaces the whole config, so local fields such as workflow rules are dropped.
- Only InvalidArgument is not retried. Namespace tasks get 30 attempts and others 5, 1 s apart, within 1 minute.
- If the DLQ write fails, the batch stops and both cursors stay, so everything in it is read again.
- Cursors live in memory and start at -1. The source cluster keeps the ack level from `last_processed_message_id`.
- The owner of a source cluster is looked up in the Worker ring by the cluster's name.
- A task of unknown type cannot enter the DLQ and blocks the batch.

## Planned deviations

- Wide events (`system.emitNamespaceLifecycleEvents`, `system.taskQueueUserDataReplicationEvents`, both off by
  default) are not emitted; a warning is logged if one is enabled.
- Operator repair and the CHASM transport of the Go executor are not ported.
- `Stored` keeps unknown fields of a replaced config, which Go drops.
- A DLQ merge deletes the merged messages but does not advance the DLQ ack level. SQL queues number messages from
  `MAX(message_id) + 1`, so IDs start at 0 again once the DLQ is empty, and Go's ack level then hides new messages
  from reads and merges. Read from the Go source and seen in a Rust test that copied Go. By the same source, a Go
  purge without an end ID sets the ack level to the largest ID and hides all later messages.
- Tasks fetched over gRPC lose fields that this version does not know, also in the DLQ.
- A missing client for a remote cluster is logged; Go panics.
- A failed queue cleanup is repeated; Go skips to the next watermark.

## Next steps

1. Executor and DLQ merge with SQLite tests.
2. Consumer with cluster changes and cleanup.
3. Server wiring behind an explicit environment variable; default Worker startup stays rejected.
4. `evals/cmd/evals/namespace_replication.go` and `.github/workflows/namespace-replication.yml`.
