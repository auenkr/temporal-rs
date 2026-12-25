# HistoryV2 sender restart and the first durable checkpoint

Dispatch `namespace-smoke.yml` with `global_restore=true` and
`sender_checkpoint=true`. The four jobs use a Go receiver and either Go
(`go`) or Rust (`sender`) sending History. Go Frontend, Matching, Worker and
the receiver remain running. Only sending History gets SIGTERM and restarts.
This is a graceful restart comparison, not a process crash or failover.

The relay observes real shard 1 sync messages. Cold runs withhold them from
the sender. Warm runs forward them until Admin GetShard shows a reader for
standby (cluster 2, shard 1) in replication queue 3. Both runs hold a start
and its batch watermark before delivery. The receiver must report missing history
with redirection disabled and the source must have exactly two events.

Actions 51790200492 job 160109551592 showed that Go Frontend maps missing
history to `InvalidArgument` with the exact `errHistoryNotFound` message.
Accept that response or NotFound, never arbitrary argument errors.

Go Admin GetShard calls History, which reads persistence. Check the scope
again through the replacement History with shard 1 reconnects paused. A
missing reader is logged as -1. Never infer a durable cursor from wire ack
alone. The replacement stream must send a watermark before the test writes
an independent marker workflow on shard 1. Require exact marker history and
both wire and durable exclusive cursors beyond the marker task ID.

Go `StreamSenderImpl.catchupBeginWatermark` falls back to the current end
when a reader is absent. A later marker can therefore replicate without
recovering the earlier start. With a reader, require redelivery of the
original task ID and protobuf equality of both complete histories. This
comparison does not exercise administrative backfill, tiered priorities,
state-based replication or a restarted receiver.

## Live evidence

Actions 51791041311 on db86d956 passed all four cases. Each wire baseline
was 1048576. Both missing readers stayed absent across restart. Both warm
readers stayed at 1048576. All four markers matched exactly at two events,
with final wire and persisted exclusive cursors 2097160.

| Sender | Reader | Job | Held task | Replay | Replica events | Marker task |
| --- | --- | --- | --- | --- | --- | --- |
| Go | absent | 160112339899 | 1048579 | none | missing | 2097156 |
| Rust | absent | 160112339762 | 1048581 | none | missing | 2097157 |
| Go | persisted | 160112340003 | 1048582 | 1048582 | 2 | 2097158 |
| Rust | persisted | 160112340111 | 1048581 | 1048581 | 2 | 2097157 |

The source retained both events in every case. A healthy later cursor does
not prove that the receiver obtained the pending start before the first
checkpoint. No runtime change is warranted by these results.
