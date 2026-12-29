# Loaded build IDs in partition reports

Base `b4d3a0548` pins Go `6f1263af4e13f70502187053004d4680d582e043`.
The release audit at `bef6b20a2` pairs 44 RPCs by caller and status.
An OK response can still describe the wrong physical backlog.

In Go's `service/matching/task_queue_partition_manager.go`, `describe`
checks loaded V2 IDs and both version string formats before parsing an
unknown selector. Rust previously checked only the older version format
before parsing. An assigned V2 ID like `legacy:blue` then selected a
different physical queue with the same response key and zero tasks.
The fix changes lookup only. No task records or persistence keys change.

The Matching describe Actions fixture adds a workflow task to partition 1
of an isolated family per owner. It requires one entry and one backlogged
task for that ID, then compares normalized protobufs. Existing disposable
database and peer guards apply. This case assumes only one loaded queue
matches the string. Go map iteration gives no stable tie breaker if two
loaded queues share the same external name. Actions 52581960493 passed at
`849ad7b0d`, including this case.

## Version sets, sticky partitions and idle partitions

Go differences found by reading `describe`, `getPhysicalQueue` and
`getVersionedQueue` in the same file, on branch `t3/claude-matching-backlog`:

- A task of a version set is stored in the unversioned queue; the queue of
  the set only matches it. Go has no name for a set in the response, so a
  loaded set is described as the unversioned queue under the empty key.
  Rust described the queue of the set under that same key, which could hide
  the real backlog from DescribeTaskQueuePartition, the partition scaler
  and `approximate_backlog_count`.
- `__unversioned__` as a build ID selects any loaded queue without a
  deployment. Without one, it is an ordinary build ID.
- Partitions without versioning (sticky, worker commands) reject versioned
  queues with Internal. Rust created one, with the same database name as
  the default queue of that partition.
- Describing with `OnlyIfLoaded` marks nothing alive, and otherwise only
  the described queues. Rust always marked the default queue when it looked
  up a versioned one. The scaler describes this way, with version names, so
  its polls could keep idle partitions loaded. ForceLoadTaskQueuePartition
  does not mark a loaded partition alive in Go either.

Use `Manager::physical` for tasks and polls, and `physical_unmarked` for
reports.

The fixture tests idle partitions 5 and 6, above the read count of 3. A root
that is loaded again loads the partitions below it, which would hide the
unloading. `describe.yaml` sets an idle time of 8 seconds for those queues only.
Matching serves metrics on 9097 for `EVALS_SCENARIO=matching_describe`.

Metrics reporters turn `-` into `_` in tag values: queue `set-go` is
reported as `set_go`. Go also failed the first gauge check because of this.

Results on Actions:

- 52585083653, `9fffcef46`, new cases without the fix: Go passed all but the
  gauge check. Rust failed the version set, `__unversioned__`, sticky and idle
  cases. The gauge check was wrong then, so Rust's old gauge was never measured.
- 52588706071, `d5ef0b057`: comparison passed, including the gauge. Idle
  partitions unloaded after about 8.0 seconds in Go and 8.1 in Rust.
- 52588634399, `d5ef0b057`: Clippy, unit tests, Go reference cases and
  backlog interop on SQLite, PostgreSQL and MySQL passed.

Limits:

- The comparison swaps Matching only, on PostgreSQL. Worker commands
  partitions share the rejection code, but only sticky ones were tested.
- An eager grant in Rust still marks the default queue alive through
  `physical`. Go marks only the granted queue. Not changed or tested.
