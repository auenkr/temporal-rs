# M8: namespace replication consumer and executor

Rolling handoff. Codex M5 inherits this work if M8 stops.

- Branch: `t3/claude-m8-namespace-replication-worker`, base `a80f8b3e` (main).
- The branch is not `worker/**`, so CI and `lock.yml` must be dispatched with `gh workflow run <file> --ref <branch>`.

## Status

| Part | State |
| --- | --- |
| Task executor and DLQ merge, `temporal-namespace-store/src/replication.rs` | CI tests pass, applied live by the Rust Worker |
| Consumer, `temporal-worker/src/replicator.rs` | CI tests pass, live comparison passes |
| Opt-in wiring, `temporal-server/src/services/worker.rs` | live comparison passes |
| Admin `MergeDLQMessages`, Namespace type | live: a Rust frontend merged a message written by a Go Worker |
| Live two-cluster eval, `evals/cmd/evals/namespace_replication.go` | passes |

Actions runs:

- 51706875827 (CI): build passed, clippy and one DLQ test failed. Both causes are fixed in the next commit.
- 51706876747 (live eval): the harness stopped a Go process before it handled signals; no worker was compared.
- 51707645576 (live eval) on `a9cffc90`: passed. Four records per stage are the same for Go, Rust and Go Workers. The
  Go frontend merged the messages written by the first Go Worker and the Rust Worker.
- 51707644739 (CI) on `a9cffc90`: passed, the check job and the whole eval matrix.
- 51711590229: cancelled by a newer push.
- 51712046972 (live eval with DLQ takeovers, clippy with `worker-batch`) on `111acdc9`: no result yet.

The live eval runs Go, Rust and Go Workers in turn on two clusters with Go frontends, History and Matching. Each
stage covers catch-up after a stop, create, update, a name collision into the DLQ, user data in both directions and
failover to versions 2 and 11, and compares the records with those of the first stage. At the end a Go and a Rust
frontend merge the DLQ. Pushes to the listed paths start `namespace-replication.yml` on this branch.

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

## Ack level of the namespace DLQ

Read from the Go source (`sql/queue.go`, `namespace_replication_queue.go`, `dlq_message_handler.go`). The live check is
`evals/cmd/evals/namespace_dlq.go`; run 51712046972 on PostgreSQL has no result yet.

- A new message gets the highest stored ID + 1, so IDs start at 0 again when the DLQ is empty. The ack level in
  `queue_metadata` stays. Go and Rust read, merge and purge only above it.
- So after Go has emptied the DLQ with ack level N, messages with IDs up to N are hidden from both. Their rows stay.
  Nothing reports them.
- A Go merge of an empty DLQ stores 0, which hides the next message. A purge without an end stores the largest int64,
  in Go and in Rust, which hides all later messages.
- Go's SQL store updates this ack level only at version 0, so just the first merged page or purge can set it. Later
  updates fail with a log line. Rust uses the real version, so a Rust purge can still raise it.
- A Rust merge never raises the ack level, so it hides nothing new. It cannot show what a stored one hides.
- Rows are deleted before the ack level is written, so every row that is left is unmerged. Resetting the ack level
  should therefore recover hidden messages.
- With a page token, Go deletes from the ack level to the end of the page, so also rows that the page skipped. Rust
  deletes only the IDs from the first to the last message of the page.
- Workers deliver at least once: a stop between the DLQ write and the next poll makes the next Worker write the task
  again. Versions make a repeated task a no-op.
- Queue v2 (History's DLQ) does not have this problem by its source: a delete keeps the row with the highest ID and
  moves `min_message_id` past it (`GetDeleteRange`, `queue_v2_util.go:138`). M7 will test a refill.
- Two merges at the same time, or a merge during a refill of an emptied queue, can still meet reused IDs. Not tested.

## Deviations

- Wide events (`system.emitNamespaceLifecycleEvents`, `system.taskQueueUserDataReplicationEvents`, both off by
  default) are not emitted; a warning is logged if one is enabled.
- Operator repair and the CHASM transport of the Go executor are not ported.
- `Stored` keeps unknown fields of a replaced config, which Go drops.
- A DLQ merge does not advance the DLQ ack level and deletes only the messages of its page (see below).
- Tasks fetched over gRPC lose fields that this version does not know, also in the DLQ.
- A missing client for a remote cluster is logged; Go panics.
- A failed queue cleanup is repeated; Go skips to the next watermark.

## Next steps

1. Record 51712046972 and a CI run of `111acdc9` or later.
2. Not covered live: queue cleanup (every 5 minutes, only SQLite tests), Rust frontends, History or Matching next to
   the Rust Worker, more than one Worker in a ring, and other databases than PostgreSQL.
3. Wide events, operator repair and the CHASM transport.
