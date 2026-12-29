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
loaded queues share the same external name. Runner results are pending.
