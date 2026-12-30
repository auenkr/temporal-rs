# Tiered replication stream checkpoints

Go pin 6f1263af4e13f70502187053004d4680d582e043. See
go/service/history/replication/stream_sender.go (recvSyncReplicationState,
getTaskPriority and getSendCatchupBeginInclusiveWatermark) and
replication_reader_group.go. The existing Rust receiver already waited for
both priority watermarks. Rust History as sender had only one cursor and
rejected every tiered acknowledgement.

## Sender contract

- history.EnableReplicationTaskTieredProcessing defaults to false.
  Single-stack streams still send unlabelled frames and reject priority
  ACKs. A mode change ends the stream so a reconnect can select new cursors.
- In tiered mode HIGH and LOW scan independently, alternating when both
  are ready. Supported unspecified HistoryV2, activity and transition tasks
  default to HIGH. Both frame and task carry the lane priority. Empty
  frames advance the other scan. Pause and resume affect only their lane.
- Both priority states are required. Validate the inclusive minimum,
  prior persisted and stream-local progress and each lane's sent bound
  before updating the reader. Persist universal immediate scopes in order
  overall minimum, HIGH, LOW. Cleanup reads the first. Remote reader
  progress for failover uses HIGH minus one and HIGH's timestamp.
- A one-scope reader seeds both scans. A canonical three-scope reader
  resumes each lane independently. Single-stack mode uses its minimum.
  Repeated ACKs remain eligible for throttled shard writes.
- The Go receiver advertises namespace isolation even without active
  isolated lanes. The capability bit alone is accepted. The pinned sender
  uses the fixed priority scopes and does not implement isolated lane
  scheduling here. Rust still rejects nonempty isolated ACK state, extra
  scopes, predicate groups and tagged receiver traffic. It cannot safely
  infer retirement from an omitted namespace. No per-namespace isolation,
  Go rate limiter parity or new task conversion support is claimed.

## Focused evidence

[Workflow](../../.github/workflows/history-tiered-ack.yml) uses two separate
Actions jobs with fresh PostgreSQL active and standby stores, one-task
batches, immediate shard writes and transition history disabled. Only
active History changes. The Go standby first establishes a native reader.
Stop standby, create a workflow on shard 1 and read the direct History
stream. After observing both lanes, the harness explicitly ACKs the empty
LOW scan past the HIGH HistoryV2 task. It leaves HIGH at the task ID.
This split ACK is synthetic. The initial and final ACKs come from Go.
Read the actual shard protobuf for reader 8589934593, close the shard,
reopen the stream and require the same protobuf task and three unchanged
positions. Restart Go standby and require exact local history equality
with redirection disabled plus an advanced durable minimum.

[Run 52744834546](https://github.com/auenkr/temporal-rs/actions/runs/52744834546)
at 0005e63da passed both service comparisons and all five focused Rust
tests. The jobs failed only at rustfmt. Commit 4b736a28e applied the
runner diff and [formatting 52746684821](https://github.com/auenkr/temporal-rs/actions/runs/52746684821)
passed. The earlier YAML validation failure 52744738154 started no jobs.

| Active History | Epochs | Overall and HIGH | LOW | Native next | Events |
| --- | --- | ---: | ---: | ---: | ---: |
| [Go](https://github.com/auenkr/temporal-rs/actions/runs/52744834546/artifacts/18238234908) | 1 to 2 | 1048581 | 1048584 | 2097152 | 2 |
| [Rust](https://github.com/auenkr/temporal-rs/actions/runs/52744834546/artifacts/18238453038) | 1 to 2 | 1048581 | 1048582 | 2097152 | 2 |

The first LOW bound past the held task differed between jobs. The check
compares each sender's exact emitted position to its own SQL checkpoint
before and after reacquisition. Neither skipped the held task. HIGH ahead
of LOW, failover ID and time, pause decoding, mode mismatches, malformed
bounds and isolation rejection have unit coverage. A real LOW payload,
live flow-control stalls, dynamic reconfiguration, Rust standby and
default flush timing were outside this focused run.
