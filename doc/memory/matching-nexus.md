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

The trace checks caller-visible gRPC statuses, not internal server receipt;
the payload and table assertions are independent of that trace.

## Multi-host and restart control

Actions 51941924902 passed `matching_nexus_hosts` once per implementation at
`4f719facdb0817449cf374aa58e69d9235fa1f2f`. Only the primary Matching
implementation changes. The peer, Frontend, History and Worker stay pinned Go.
Matching 51941974340 passed clippy, component tests, reference and SQLite,
MySQL and PostgreSQL backlog checks at the same SHA.

- Restart the sole Matching process against the same PostgreSQL store. Verify
  its PID and executable, compare the complete external endpoint entry and
  table version, and re-read the Nexus CURRENT deployment, routing config and
  queue version. The loopback fixture receives one POST to `/completion/capture`
  with a request ID and JSON input. Describe returns the completed result.
  Go History performs the HTTP transport; this is not a Rust HTTP client test.
- An unversioned poll competes with CURRENT polls for success and failure.
  Check worker requests, tokens, dispatch outcomes and duplicate NotFound.
  M4's Nexus handler counters from `17f581fc` coexist with the prior reply
  translation. Live `nexus_task_requests` samples on both primaries: 3 polls,
  2 completed and 2 failed replies including duplicates, noninternal with
  `_unknown_` client. Run 51940506352 exposed a harness assumption: Tally
  converts namespace hyphens to underscores. Background internal polls vary
  with scrape time and are not asserted.
- Use M6's peer helper from `b392ba91`. Wait for History's two-host resolver,
  one endpoint reader and one Aborted nonowner, and both Matching resolvers
  agreeing on split Nexus root/child keys. In each owner orientation forward
  a child dispatch to a root poll and a child poll to a root dispatch. Verify
  responses and late rejection at the root. Delete through the endpoint owner
  and verify the empty table and version increment.

This covers clean restart and peer join, not a kill during a pending request,
Rust-only peer pairs, deployment ramping, or asynchronous external callbacks.
No additional Matching behavior divergence appeared in this control.

## Four Matching pairings and owner loss

The extended `matching_nexus_hosts` runs against the unchanged Matching code
at `16d877fc3efe2211df5d528a7e5c49ceca2276fe`. Actions 51944089050 passed
all four pairs and 51944156415 passed the original three-iteration Nexus
trace at `8f315f998523c6ca186d22095e5a4f3d42fa5e44`. Actions 51945805531
passed the stricter interruption and queue-specific counter checks at
`287987868e88ec841fe4ee82f1aa6c2a7c1153f7`.

- Fresh PostgreSQL databases for Go/Go, Rust/Rust, Go/Rust and Rust/Go
  (primary/peer). Check both `/proc` executable identities after the primary
  restart. Both resolvers agree on opposite root/child placements for two
  queues per pair. Other services remain pinned Go.
- Before canceling a pending child poll, wait for exactly one root
  `forwarded_per_tl` sample for that queue, partition 0, Nexus and
  `PollWorkflowTaskQueue`. The namespace `forwarded` counter uses
  `AddWorkflowTask` and role `matching`; require positive, not equal totals,
  since unrelated forwarded work shares it. CancelOutstandingPoll returns
  success and the pending poll ends without a response payload.
- In each placement exercise both child dispatch and child poll. Cancel a
  start dispatch after receipt of its worker token, require Canceled, dispatch
  a separate cancel-operation payload over the same path, then expect NotFound
  for the interrupted task's late completion. This checks eventual cleanup by
  the next round trip, not synchronous cancellation across transport hops.
- After the forwarding probes, update the external endpoint and SIGKILL its
  verified owner (7235 in all four runs). The previous Aborted reader at 7335
  must serve the exact version-2 entry, reject the stale write, and delete to
  an empty version-3 table. Check a fresh external operation's HTTP input and
  durable result before deletion. No rejoin, simultaneous owner loss during
  dispatch, or async external callback is claimed. No runtime change needed.
