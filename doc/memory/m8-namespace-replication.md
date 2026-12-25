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
- 51712046972 (live eval with DLQ takeovers, clippy with `worker-batch`) on `111acdc9`: passed.
- 51712742995 (CI) on `2f6aab93`, the same code: running. It has the first run of the tests for the page token and
  for a persisted ack level.

The live eval runs Go, Rust and Go Workers in turn on two clusters with Go frontends, History and Matching. Each
stage covers catch-up after a stop, create, update, a name collision into the DLQ, user data in both directions and
failover to versions 2 and 11, and compares the records with those of the first stage. Then a Go and a Rust
frontend read, merge and purge the DLQ side by side. Pushes to the listed paths start `namespace-replication.yml` on this branch.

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

From the Go source (`sql/queue.go`, `namespace_replication_queue.go`, `dlq_message_handler.go`), checked live on
PostgreSQL by `evals/cmd/evals/namespace_dlq.go` in run 51712046972. Go and Rust frontends showed the same messages in
each state; rows and ack level were read from the database:

| Step | Rows | Ack level | Visible in both |
| --- | --- | --- | --- |
| Rust merges all, then a refill that is delivered twice (Rust Worker, simulated crash, Go Worker) | 0, 1 | none | both |
| Go merges both; the repeated task changes nothing | none | 1 | none |
| Refill, then one delivered twice (Go Worker, simulated crash, Rust Worker) | 0, 1, 2 | 1 | only 2 |
| Rust merges, then Go and Rust merge again | 0, 1 | 1 | none; the task of row 0 is not applied |
| One more message, merged by Go; its ack update fails (seen in its log) | 0, 1 | 1 | none |
| One more message, then the ack level is reset with SQL | 0, 1, 2 | none | all; a Rust merge applies them |
| Go merges an empty DLQ, then a refill | 0 | 0 | none |
| Go or Rust purges without an end, then a refill | 0 | largest int64 | none |

The crash is simulated: the Worker is stopped and the source's ack level is set back with SQL. The page token case has
only a Rust test. MySQL, SQLite and Cassandra were not checked live.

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
  recovers hidden messages, see above. Set `version` to 0 too, or Go cannot update it again.
- With a page token, Go deletes from the ack level to the end of the page, so also rows that the page skipped. Rust
  deletes only the IDs from the first to the last message of the page.
- Workers deliver at least once: a stop between the DLQ write and the next poll makes the next Worker write the task
  again. Versions make a repeated task a no-op.
- Queue v2 (History's DLQ) does not have this problem by its source: a delete keeps the row with the highest ID and
  moves `min_message_id` past it (`GetDeleteRange`, `queue_v2_util.go:138`). M7 will test a refill.
- Two merges at the same time, or a merge during a refill of an emptied queue, can still meet reused IDs. Not tested.

## ID reuse investigation

Branch `t3/claude-m8-dlq-id-reuse` (from `cd601ad6`), first run: Persistence 51713978462 on `d7f7bddf`, not finished yet.
The expectations are in `evals/history/testdata/persistence/namespace_dlq_test.go`: every mix of Go and Rust writers,
merges and purges on PostgreSQL, MySQL and SQLite, as is and with two protections that exist only in that fixture.

- `high-water`: a trigger on `queue` that gives each dead letter a new ID, also those that Go writes. It is a schema
  change that an operator would have to install.
- `anchor`: a row kept at the ack level, and Rust merges that leave their last row there. No schema change.

In the Rust code, a merge deletes a row only if its content is still what it applied, and
`NamespaceReplicationQueue::get_hidden_messages_from_dlq` lists rows up to the ack level without changing anything.
No service calls that listing.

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

1. Record CI run 51712742995.
2. Coordinator's decision: the stored ack level stays respected and hidden rows are not purged. Defaults change only
   after options and evidence are reported. Branch `t3/claude-m8-dlq-id-reuse` investigates ID reuse, see below.
3. Not covered live: queue cleanup (every 5 minutes, only SQLite tests), Rust frontends, History or Matching next to
   the Rust Worker, more than one Worker in a ring, and other databases than PostgreSQL.
4. Wide events, operator repair and the CHASM transport.
