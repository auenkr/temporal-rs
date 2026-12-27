# History workflow option probes

Base `68ee3ba3`, Go submodule `6f1263af`. In `service/history/api/updateworkflowoptions/api.go`, Go acquires a running execution before validating the override. A pinned request without a version on an unversioned workflow returns FailedPrecondition, not the structural InvalidArgument. A workflow already pinned inherits its effective deployment. History's reset path already owns the host-wide Matching membership cache and reactivation signaler. Validate the requested override against the workflow queue, then use the merged override for reactivation only after a changed update commits.

Go Frontend drops History's `update_time`. The `history_options` scenario therefore calls History directly with peer tracing, checks full and partial priority updates, identical replay, an incomplete legacy mask and a missing pinned version. Seed `fleet:member` as draining via Go Matching, reject `fleet:missing`, pin to the member and replay without a version. Draining deliberately skips reactivation; delivery to a drained version is not covered. Read DescribeMutableState's database view, public Describe and history before restart, after same-implementation restart and after Go takeover on the same database. Exactly three attributed events should survive. No poller consumes the workflow task.

Use the `History workflow options` Actions job and inspect `history-options` artifacts (`history-peers/{go,rust}/direct.jsonl`, `readback.txt`, process proofs and logs). Only a successful paired run establishes runtime parity; source inspection is not a passing result.

## Actions evidence, 2026-12-27

- `52058800702` at `846c98d0` passed the initial five-call priority and error comparison (artifact `17955294060`).
- `52059226803` at `49e4eaa97ee6863eca448bac9e15fa50e0d532b1` passed the expanded eight-call comparison, exact direct trace diff, readback diff and formatting checks. Job `160968116844` logged `OPTIONS events=3 priority=3 build=member` six times: Go → Go → Go and Rust → Rust → Go. The latter verified History PIDs `22161 → 22272 → 22304`. Artifact `17956446331`, SHA-256 `93dee7ca2fb4cf586b6e89eed5607c4dbc2980361ae5d7075a7502053531cfad` (three-day retention).
