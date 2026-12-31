# MySQL Continue-As-New rollback

Go 6f1263af4e13, common/persistence/sql/execution.go UpdateWorkflowExecution,
appends predecessor then successor before txExecuteShardLocked. A stale
predecessor version rolls back the current pointer and mutable state while
both histories survive. Keep the ordinary Rust store API compatible.

Rust History also has a guarded publication API. For MySQL updates with a
successor and history, keep both appends, tree metadata, pointer and both
execution writes inside the shard transaction through the final owner check.
A rejected version leaves no nodes to expose to a successor owner.

Dispatch Persistence with only reset_fences=mysql_continue. The isolated
MySQL 8.4 job runs Rust first, then runs a Go test from the pinned module
against the same disposable schema. No external service or schema change
is required. The SQL comparison includes all columns except shard_id,
including both run IDs, serialized states, history blobs, transaction IDs
and branch metadata. Payloads are opaque store fixtures.

| Go shard | Scenario | Ordinary Rust | Guarded Rust |
| --- | --- | --- | --- |
| 21 | predecessor version 3 against stored 1 | 11 | 17 |
| 21 | retry with version 2 | — | 12 |
| 23 | range 10 after takeover to 11 | 13 | 14 |
| 23 | retry by owner 11 | 16 | 15 |

The takeover is a deterministic range change before the write. It tests
stale-owner rejection and recovery, not concurrent COMMIT scheduling.
After either rejection Go and ordinary Rust keep two nodes and one tree.
Guarded Rust keeps none. All retain only the unchanged predecessor and
its current pointer. Successful retries converge on two executions, two
nodes, one tree and the successor pointer. Go's MySQL session enables
clientFoundRows for replaying identical history upserts.

## Concurrent takeover

The same isolated selector also exercises two overlapping schedules on
the disposable MySQL 8.4 service. Go wraps the shard transaction's Commit
and Rust uses a test-only task-local gate. Both stop after all execution
writes. File signals coordinate clients, and Performance Schema must
confirm lock contention before the test releases either barrier.

| Wait observed | Go | Ordinary Rust | Guarded Rust |
| --- | --- | --- | --- |
| takeover waiting on the writer's shard record before commit | 41 | 31 | 32 |
| issued COMMIT pending and takeover waiting for global write access | 43 | 33 | 34 |

The second schedule uses FLUSH TABLES WITH READ LOCK on a dedicated
connection in the disposable Actions service only. It demonstrates a
server-blocked COMMIT. The first schedule separately proves shard locking
without a global barrier. A third connection checks visibility while blocked.
The takeover transaction checks the successor pointer, both runs, both
history nodes and the tree before committing range 11. A stale range-10
successor update must fail, then range 11 must advance the successor.
All four tables must match Go after recovery, with no InnoDB deadlock
counter increase. These are controlled orderings, not a load test.

[Actions 53035391693](https://github.com/auenkr/temporal-rs/actions/runs/53035391693)
passed all six overlap cases at 19f3d858c. The enabled lock_deadlocks
counter in information_schema.INNODB_METRICS did not increase. Use that
counter on MySQL 8.4 because SHOW GLOBAL STATUS LIKE 'Innodb_deadlocks'
returned no row in the disposable service.

## Bounded repeated ownership changes

The same selector advances ordinary Rust shard 51, guarded Rust shard 52
and pinned Go shard 53 from range 10 through 16. Each round seeds four
fresh workflows per shard. Two Continue-As-New transactions stop at commit
while Performance Schema confirms the takeover connection is waiting on
the shard record with two distinct shared lock holders. After takeover,
the other two workflows submit the old range concurrently. Both must fail
with ownership loss and both must succeed on a single retry at the new range.

The observer checks every current pointer and counts executions, nodes and
trees before release, after rejection and after retry. Only ordinary writes
publish history early. Each round compares all four tables against Go,
including previous rounds, and checks the enabled InnoDB deadlock counter.
This is six controlled handoffs per path, not a throughput benchmark.

[Actions 53036094956](https://github.com/auenkr/temporal-rs/actions/runs/53036094956)
passed at 5a93a9ed4. Each path completed 24 workflows across six handoffs,
including 12 stale requests recovered on their first retry. Final state per
shard was 48 execution rows, 24 current pointers, 48 nodes and 24 trees.
No InnoDB deadlocks were recorded during the measured rounds.

## Lost acknowledgement after a successful commit

Earlier cases checked a blocked commit and rejected stale owners. They did
not retry an already committed Continue-As-New on a different implementation.
The same focused selector now hides the final successful MySQL commit reply
at the test transaction boundary. It preserves prior history acknowledgements
and real commit errors. This models an ambiguous result without disconnecting
MySQL. The writer must receive the injected Unavailable.

Shard 60 keeps one uninterrupted pinned Go commit as a byte comparison.
Shard 61 retries Go with Go. Shards 62 and 63 retry Go with ordinary and
guarded Rust respectively. Shards 64 and 65 retry ordinary and guarded Rust
with Go. All use identical run, event, transaction and branch IDs. The
observer compares the four durable tables before advancing range 10 to 11,
then again after replay. The retry must report CurrentWorkflowConditionFailed
with the running successor ID, as in Go execution_util.go
assertRunIDAndUpdateCurrentExecution. The caller can reconcile that conflict
with the committed successor. The store does not return a second success.

[Actions 53036672662](https://github.com/auenkr/temporal-rs/actions/runs/53036672662)
passed at acba99c26. All five replays matched the Go conflict and preserved
one predecessor, one successor, one successor pointer, two history nodes
and one tree. No production behavior change was needed.

## Delayed replay after a second Continue-As-New

The immediate replay cases cannot detect a conflict reporting the requested
successor instead of the latest run. Shards 70–75 mirror 60–65, with pinned
Go advancing B to C before the new owner repeats A to B. Shard 70 preserves
an uninterrupted three-run chain. The observer compares the entire chain
against it before and after retry, including B's closing node on B's branch.

Go common/persistence/serialization/serializer.go WorkflowExecutionStateFromBlob
restores a nonempty CreateRequestId missing from RequestIds as a workflow
start at event 1. Rust's SQL conflict path decoded the wire fields directly,
so a legacy C blob with only an attached request lost its start request in
the error. MySQL update conflicts now fill only the missing entry in memory.
No stored bytes, ownership checks or history publication rules change.
The retry must report C, first run A, version 19, the restored start and
the existing attached request at event 5. The single current pointer stays
on C with three execution rows, four history nodes and two branch trees.

[Actions 53037303787](https://github.com/auenkr/temporal-rs/actions/runs/53037303787)
passed at d1413ccff. The Go replay and four delayed cross-implementation
replays all returned the latest run and preserved every compared row.

## MySQL creation conflicts on older records

Update replay covered a missing start entry, but creation used a separate
conflict path. MySQL now restores that entry when constructing the conflict
for BrandNew, UpdateCurrent and BypassCurrent as well as update replay.
The selector uses shards 80–88, each shared by pinned Go and Rust, with
no history appends. It checks all three rejected creates and verifies
unchanged executions and current_executions after each implementation.

Go sql/errors.go and execution_util.go read the request IDs and chain root
from serialized state when both payload and encoding are nonempty. Only
a nonempty blob CreateRequestId missing from its map gets event 1. An
explicit entry wins even if its event differs. A blank blob ID does not
fall back to the column. Missing payload or encoding uses the column alone,
including an empty key, with no chain root. Run ID, state, status and start
time come from the current row. MySQL's creation join takes the version
from executions (37 in this fixture), even when current_executions says 91.
The test compares these fields, the conflict text and request event metadata
directly with pinned Go for each mode.

[Actions 53037973753](https://github.com/auenkr/temporal-rs/actions/runs/53037973753)
passed at ee70043b5. All 27 creation conflicts matched pinned Go and kept
the original rows intact. No additional status or version correction was
needed.
