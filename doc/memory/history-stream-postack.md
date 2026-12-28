# Native stream post-ack receiver restart

Actions `52190889790` attempt 1 passed at `0b9d388a988b19f717ebe024e0de6ab2f1627ed7`
from `04467fbd5`, Go pin `6f1263af4e13f70502187053004d4680d582e043`.
Only the isolated `native_stream` pair ran on disposable PostgreSQL. Pair job
`161395218323` produced `history-stream-evidence` artifact `18007884285`.

| Source | Job | Raw artifact | Go receiver PID / listener inode before → after |
| --- | --- | --- | --- |
| Go | 161390104399 | 18008372546 | 23559/52246 → 24146/53591 |
| Rust | 161390104088 | 18008357668 | 23945/52664 → 24611/54690 |

Both sources replayed task 1048581 exactly before acknowledgment across
shard epoch 1 → 2. Reader 8589934593 stayed at 1048576 until native delivery
of the two-event history. `ack.json` records the first Go receiver and SQL
checkpoint 2097152. After stopping the standby, closing source shard 1 and
starting the standby again, the source shard row retained 2097152 at epoch 3.
`trace.json` binds the replacement listener to the same source as `before.json`.
The receiver's local history matched the original two events byte-for-byte
under deterministic protobuf serialization. A new termination then replicated
exactly once, with equal three-event histories. Pairing checks each lane's
hashes internally, not across unrelated random workflows.

This tests graceful Go receiver replacement with accelerated checkpoint
updates, not Rust receiver replacement, abrupt failure or default timing.
Post-ack checks detect duplicate persisted events, not silent wire redelivery.
The producer's pairing script checks `ack.json`; older supplemental validators
only cover the original trace fields. No strict unary changes or attribution
to the earlier `04467fbd5` run.
