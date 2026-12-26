# Frontend batch operations

Run `frontend-trace.yml` with `scenario=frontend_batch`, `strict=false`
(focused inventory), one iteration on fresh PostgreSQL databases. The M5
overlay verifies the listener and records completed calls to 127.0.0.1:7233.
Only Frontend changes. History, Matching and the restarted system Worker
remain pinned Go `6f1263af4e13f70502187053004d4680d582e043`.

Actions 51995091285 at `3e9c9471a` demonstrated an InvalidArgument message
difference: Go reported unknown target execution type `999`, Rust reported
`Unspecified`. The prost enum accessor falls back to its default for unknown
values. Format known variants by name and unknown ones as their raw signed
integer. The rejection and expected operation type are unchanged.

Actions 51997071394 passed at `41c8a26f8a0a489095c75d4562dd253f8fcfc064`.
All 13 validation status protos matched, including Activity, Unspecified,
999, -1, conflicting selectors and malformed visibility query. Each side
also rejected stopping an ordinary workflow. Per-side trace OK/InvalidArgument:
StartBatchOperation 2/9, ListBatchOperations 4/1, DescribeBatchOperation 4/1,
StopBatchOperation 1/3. Eventual visibility can change successful read counts.

The existing restartWorker fixture queues an explicit signal batch with the
system Worker offline, describes it running, lists it, and stops it. A second
query batch signals a live workflow after the Go Worker restarts. The fixture
checks the workflow result, counts, start and activity payloads and stats memo.
Page size one returned two distinct jobs then an empty terminal page on both
sides. Describe agreed on type, state and identity; the stopped job retained
its reason and target and was Failed, the executed job Completed. This is not
coverage of every mutation type, standalone targets or cross-server token reuse.
