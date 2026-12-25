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
- 51712742995 (CI) on `2f6aab93`: passed, the check job and all evals.
- On `t3/claude-m8-dlq-id-reuse`: 51714777322 (CI) on `2de54cde` and 51717437281 (Persistence) on `79fdc1ca` passed.
  51713978462 (Persistence) failed because the test harness could not decode the answer of a Rust merge.
- This branch with that one merged: live eval 51720600082 on `7ca9e4c4` passed, with the guarded delete. CI 51720956884
  on `0e1211cb` (the same code, formatted) passed, the check job and all evals.
- 51721021958 (Persistence) on `0e1211cb` failed in the new test of identical content on all three databases. The test
  was wrong: it expected Go and Rust to write the same bytes for a task. The other DLQ tests passed.
- 51724059928 (Persistence) on `56621dac`, which corrects that test and changes no other code: passed on PostgreSQL,
  MySQL and SQLite, each with the 132 outcomes and all 40 cases of an interrupted Rust merge.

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
no live check. MySQL, SQLite and Cassandra were not checked live.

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
  deletes only rows that it applied and whose content is unchanged (before the merge of
  `t3/claude-m8-dlq-id-reuse`, the IDs from the first to the last message of the page).
- Workers deliver at least once: a stop between the DLQ write and the next poll makes the next Worker write the task
  again. Versions make a repeated task a no-op.
- Queue v2 (History's DLQ) does not have this problem by its source: a delete keeps the row with the highest ID and
  moves `min_message_id` past it (`GetDeleteRange`, `queue_v2_util.go:138`). M7 will test a refill.
- Two merges at the same time, or a merge during a refill, can meet reused IDs: see the investigation below.

## ID reuse investigation

Done on `t3/claude-m8-dlq-id-reuse` (from `cd601ad6`, head `c02dcb73`), then merged into this branch. The expectations are in
`evals/history/testdata/persistence/namespace_dlq_test.go`. Run 51717437281 had the same 132 outcomes on PostgreSQL,
MySQL and SQLite: 22 scenarios, Go or Rust as the first writer, and three setups:

- `current`: the database as it is.
- `high-water`: a trigger on `queue` that gives each dead letter a new ID, also those that Go writes. It is a schema
  change that an operator would have to install.
- `anchor`: a row kept at the ack level, and Rust merges that leave their last row there. No schema change.

Both protections exist only in that test. The table has the state of an unapplied task that arrived later (in the first
row, of the skipped ones). `lost` means deleted without being applied. The writer never made a difference.

| Scenario | current | high-water | anchor |
| --- | --- | --- | --- |
| Go merges with the token of a page nobody applied | lost | lost | lost |
| Go merges an empty queue while a task arrives | lost | visible | visible |
| Go merges an empty queue, or everything; then a task arrives | hidden | visible | visible |
| Go merges while Go merges the same tasks, then a refill | lost | visible | lost |
| Go merges while Rust merges the same tasks, then a refill | lost | visible | visible |
| Go merges with an old token after a Go merge and a refill | hidden | applied | lost |
| Go merges with an old token after a Rust merge and a refill | lost | applied | applied |
| Rust merges while or after Go does, then a refill (also with an old token) | hidden | visible or applied | visible |
| Rust merges in all other cases | visible | visible or applied | visible or applied |
| Go or Rust purges to an old ID after a Go merge and a refill | hidden | visible | lost |
| Go or Rust purges to an old ID after a Rust merge and a refill | lost | visible | visible |
| Go purges without an end, then a task arrives | hidden | hidden | visible |
| Rust purges without an end, then a task arrives | hidden | hidden | hidden |

- No Rust merge lost a task. A Rust purge can: the request has only an ID, which may name another task by now.
- ID reuse with Go writers can only be prevented in the database. The trigger does it, but it does not help with an
  ack level of the largest int64, or with Go merges that skip a page. IDs start at 1, as an empty Go merge stores 0.
  An installer must start above the highest row and the ack level. MySQL with a binary log needs
  `log_bin_trust_function_creators` or an administrator. The ID that writers report for metrics is then wrong.
- The anchor is not enough while Go merges, and turns some hidden tasks into lost ones.
- `NamespaceReplicationQueue::get_hidden_messages_from_dlq` lists the rows up to the ack level, with pages. The test
  checks that rows, ack level and version stay the same. No service calls it, and it neither replays nor deletes.

Limits of the evidence:

- `TestRustNamespaceDLQInterruptedMerge` interrupts the real `merge_dlq` in the Rust process, after it reads or before
  it deletes. The scenarios of the table repeat its steps instead.
- Rust purges use Go's handler on the Rust queue, not the Rust admin service.
- A test with real races lost nothing with Rust merges only (`current`), or with Go and Rust merges (`high-water`). It
  is weak for Rust: most Rust mergers finished one merge while the writers ran. It skips SQLite.
- Cassandra was not looked at.

Risks that remain by decision:

- Go merges can delete unapplied tasks, and Go or Rust purges to an old ID can too. Merge or purge from one place at a
  time, and list again before a purge with an ID.
- A purge without an end hides all later tasks. Give the ID of the last listed message instead.
- The guarded delete compares content. Sources deliver at least once, so a repeated task can have the ID of the one that
  was merged. If the same implementation wrote both, the bytes are the same and the repetition is deleted as well. Go
  and Rust order the fields of a task differently (Go puts the oneof last), so a repetition by the other one is kept.
  The delete is harmless while the namespace still has what the task sets, as versions make the repetition a no-op. If
  the namespace was deleted between applying and deleting, the repetition would have created it again, and now does
  not. Without a unique ID the rows cannot be told apart.

## Deviations

- Wide events (`system.emitNamespaceLifecycleEvents`, `system.taskQueueUserDataReplicationEvents`, both off by
  default) are not emitted; a warning is logged if one is enabled.
- Operator repair and the CHASM transport of the Go executor are not ported.
- `Stored` keeps unknown fields of a replaced config, which Go drops.
- A DLQ merge does not advance the DLQ ack level and deletes only unchanged messages of its page (see above).
- Tasks fetched over gRPC lose fields that this version does not know, also in the DLQ.
- A missing client for a remote cluster is logged; Go panics.
- A failed queue cleanup is repeated; Go skips to the next watermark.

## Next steps

1. Nothing is running. Main is held; merging this branch is up to the coordinator.
2. Coordinator's decision: keep the defaults, the guarded delete and a listing that is only a library function. No
   schema, endpoint or purge changes. The risks that remain are listed in "ID reuse investigation".
3. Not covered live: queue cleanup (every 5 minutes, only SQLite tests), Rust frontends, History or Matching next to
   the Rust Worker, more than one Worker in a ring, and other databases than PostgreSQL.
4. Wide events, operator repair and the CHASM transport.

## M5 integration with History reset suppression

The clean merge 05937457581575b2f3cb2580a60209918f8f5e10 has parents
2ec0b9dc and 91e5e2b0. It preserves the namespace merge guard and
library-only listing, without changing the schema, purge or API.
Run namespace-replication.yml without inputs to build and lint the
worker-batch feature. The fixture enables the consumer independently
with TEMPORAL_WORKER_NAMESPACE_REPLICATION=true. The History controls
retain Go namespace Workers. These two comparisons exercise different
handoffs and do not demonstrate a simultaneous swap of both consumers.

Actions 51748470004 passed the PostgreSQL two-cluster Go to Rust to Go
handoff and DLQ checks. At ack 1, only ID 2 of rows 0, 1, 2 was visible.
After the fixture reset the ack to -1, Rust merged all three. An empty
Rust merge left -1 unchanged. An empty Go merge set 0 and hid the next
row. Both unbounded purges set the maximum signed 64-bit ack and hid
the refill. The ID reuse risks above still apply. Persistence 51748469327
passed the MySQL, PostgreSQL and SQLite suites.

Full CI 51748469344 passed. Global restore 51748469319 passed all 28
jobs, including the five reset controls and the merged and gap cases.
The existing split modes, transition-history settings and backfill-only
relay remain unchanged. These runs used the exact merge above.
