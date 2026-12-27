# History workflow option probes

Base `68ee3ba3`, Go submodule `6f1263af`. In `service/history/api/updateworkflowoptions/api.go`, Go acquires a running execution before validating the override. A pinned request without a version on an unversioned workflow returns FailedPrecondition, not the structural InvalidArgument. Rust previously validated before loading. Explicit deployed versions still need Matching validation and reactivation; the probe does not establish parity for those.

Go Frontend drops History's `update_time`. The `history_options` scenario therefore calls History directly with peer tracing, checks full and partial priority updates, identical replay, an incomplete legacy mask and a missing pinned version. Go Frontend reads Describe and history before restart, after same-implementation restart and after Go takeover on the same database. Exactly two attributed events should survive. No poller consumes the workflow task.

Use the `History workflow options` Actions job and inspect `history-options` artifacts (`history-peers/{go,rust}/direct.jsonl`, `readback.txt`, process proofs and logs). Only a successful paired run establishes runtime parity; source inspection is not a passing result.
