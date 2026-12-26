# Matching-only Nexus RPC comparison

Base `150e81c0`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
Actions Evals 51936758682 passed at `d351a6e434cb3411688c13e865153b95589ed7ec`.
Dispatch `evals.yml` with `scenario=matching_nexus`, `iterations=3`,
`matching=rust`, `frontend=go`, `history=go`, `worker=go`. This selector
compares all Go with only Matching replaced, on fresh PostgreSQL databases.
The matrix verifies executable paths and PIDs. It skips unrelated negative
service probes and the isolated Worker matrix.

Matching 51934785955 passed at `3c36492b5941e5efb2ce0e48c6e8f88050f71d92`
with the same Rust code: Clippy, tests, Go reference comparison and backlog
checks on SQLite, MySQL and PostgreSQL. Later changes added eval assertions,
formatting, tracing and these notes only.

The harness uses the M5 `b9448575` client overlay, not a modified server.
The `evals` artifact has `trace/{baseline,rust_matching}/calls.tsv` and
`trace/comparison.tsv`. This is a separate `matching_nexus` window from
M5's broad comparison. The direct evals client recorded 99 calls on each
side, nine methods and 16 identical method/status counts. One cancellation
per iteration was sufficient; its count can vary because the fixture retries
until the poller has registered. All other counts are checked exactly.

| Matching RPC | Status counts per side over three iterations |
|---|---|
| CreateNexusEndpoint | OK 6, AlreadyExists 6 |
| UpdateNexusEndpoint | OK 3, FailedPrecondition 3 |
| DeleteNexusEndpoint | OK 6, NotFound 6 |
| ListNexusEndpoints | OK 12, InvalidArgument 3, FailedPrecondition 3 |
| DispatchNexusTask | OK 12, including 3 explicit request timeout outcomes |
| PollNexusTaskQueue | OK 15, including 3 empty canceled polls |
| CancelOutstandingPoll | OK 3 |
| RespondNexusTaskCompleted | OK 6, NotFound 9 |
| RespondNexusTaskFailed | OK 3, NotFound 3 |

The scenario checks endpoint specs, version increments, ordered pages, stale
versions, invalid wait cursors, changed-table reads, and an empty table after
deletion. It decodes worker tokens, checks both request-timeout spellings,
compares start and cancellation requests and worker response/failure protos,
and verifies that duplicate or late replies cannot complete the task again.
The timeout outcome is a successful dispatch RPC, not a gRPC deadline error.

Before the fix, 51932032955 passed the pinned Go control but Rust clamped
negative operation budgets to `0ms` and returned a generic pending-task
message. Keep the signed duration and monotonic start through queueing,
subtract elapsed time before truncating to milliseconds, and leave malformed
headers untouched. Translate missing reply registrations at the Nexus boundary
so queries retain their own error behavior.

This does not establish multi-host forwarding, endpoint owner reload after
restart, external transport, worker deployment routing, or metrics parity.
The trace checks caller-visible gRPC statuses, not internal server receipt;
the payload and table assertions are independent of that trace.
