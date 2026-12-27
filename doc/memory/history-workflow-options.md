# History workflow option probes

Base `68ee3ba3`, Go submodule `6f1263af`. In `service/history/api/updateworkflowoptions/api.go`, Go acquires a running execution before validating the override. A pinned request without a version on an unversioned workflow returns FailedPrecondition, not the structural InvalidArgument. A workflow already pinned inherits its effective deployment. History's reset path already owns the host-wide Matching membership cache and reactivation signaler. Validate the requested override against the workflow queue, then use the merged override for reactivation only after a changed update commits.

Go Frontend drops History's `update_time`. The `history_options` scenario therefore calls History directly with peer tracing, checks full and partial priority updates, identical replay, an incomplete legacy mask and a missing pinned version. Seed `fleet:member` as draining via Go Matching, reject `fleet:missing`, pin to the member and replay without a version. Draining deliberately skips reactivation. Read DescribeMutableState's database view, public Describe and history before restart, after same-implementation restart and after Go takeover on the same database. Exactly three attributed events should survive. No poller consumes the workflow task.

Use the `History workflow options` Actions job and inspect `history-options` artifacts (`history-peers/{go,rust}/direct.jsonl`, `readback.txt`, process proofs and logs). Only a successful paired run establishes runtime parity; source inspection is not a passing result.

## Actions evidence, 2026-12-27

- `52058800702` at `846c98d0` passed the initial five-call priority and error comparison (artifact `17955294060`).
- `52059226803` at `49e4eaa97ee6863eca448bac9e15fa50e0d532b1` passed the expanded eight-call comparison, exact direct trace diff, readback diff and formatting checks. Job `160968116844` logged `OPTIONS events=3 priority=3 build=member` six times: Go → Go → Go and Rust → Rust → Go. The latter verified History PIDs `22161 → 22272 → 22304`. Artifact `17956446331`, SHA-256 `93dee7ca2fb4cf586b6e89eed5607c4dbc2980361ae5d7075a7502053531cfad` (three-day retention).

## Drained version delivery

Run `52060785616` at `18440ed5c602cd859bf77695b847f6490b810347` passed with pinned Go peers and only History varied. Job `160973079588` compared 16 option calls per side. Artifact `17957287860` (`history-options`, three days), SHA-256 `c8aad62f2e559a6f181986f552fd9c62a50ea45407f99302e8b9b383f24e7d18`.

Use separate workflow queues for fresh Go Matching membership lookups, but one version address for sender deduplication. Four DRAINED pins at revisions 17, 17, 16, 18 each committed once and returned no update time on retry. The passive receiver at `temporal-sys-worker-deployment-version:fleet:member` observed only revisions 17 and 18, in order, with `history-service` identity, `reactivate-version` name and no input. The IDs were `cce1b97e-438b-511f-be87-6fc4452658e6` and `55b521a2-76a8-55d4-8d91-dae36642f8d0`.

All six readbacks checked four persisted sender overrides and both receiver request IDs before replaying both signals and checking for duplicate events. Rust History restarted from PID 22888 to 22999, then Go took over at 23041. This verifies delivered events and durable duplicate handling, not outbound RPC counts, retries after a transport failure, or the deployment worker's reaction to delivery.
