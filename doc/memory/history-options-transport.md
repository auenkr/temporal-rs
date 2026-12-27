# History reactivation under transport failure

## Terminal statuses and caller cutoffs

Verified `8cbbf91c..903af8dd`: one commit adding 16 lines only to `doc/memory/history-options-transport.md`. Isolated follow-up `t3/history-options-client-status` changes only the eval, disposable overlay and workflow, not the production client.

Actions run `52070421538`, job `161003741888`, passed at `f56a372e722203dc19b6d0c00cd6b6b8a226bb9a` against pinned Go `6f1263af` on 2026-12-27. Artifact `17961105617`, SHA-256 `541701444ff1c252acfeb515e7fcac842747f43bbc90dcf101ce54ec66a7c7b1` (three days). The consolidated job compared 16 normal and 34 fault-mode option calls per implementation. The earlier six wire attempts below remain part of the fault run. Seven more attempts each consumed exactly one production-client call with no automatic retry:

- Revisions 19–22: the peer returned InvalidArgument, PermissionDenied, Canceled and DeadlineExceeded. Both senders reported the corresponding status; none reached the receiver.
- Revision 23: the disposable sender imposed a 750 ms deadline. The proxy observed a short wire deadline, withheld forwarding and saw the call end. Both clients returned DeadlineExceeded.
- Revision 24: the proxy forwarded to real History and withheld the reply after commit. At 750 ms the Go sender canceled its context and the Rust caller dropped the pending future. The proxy required cancellation within three seconds. `CallerCanceled` describes that caller action, not a fabricated Rust gRPC return status. Both receivers retained exactly one event.
- Revision 25: a subsequent send succeeded normally. Across six readbacks, 13 pins persisted and only revisions 17, 18, 24 and 25 were delivered. Replaying all four IDs never added events. Rust restart and Go takeover verified PIDs `22098 → 22207 → 22248`.

These are injected caller lifetimes on the asynchronous reactivation call, not cancellation propagation from the public workflow-options request. No production change was needed.

## Production-client retries (initial probe)

Go `common/resource/fx.go` wraps the History client injected into the deployment signaler in `NewRetryableClient`. Rust's `shared.clients.history()` is metered and routed but not retrying. The History host now wraps only the version reactivation client in `Retryable` using `policies::history_client` and `ServiceError::is_client_transient`, including the dynamic system-resource-exhaustion policy. This also covers the shared reset signaler.

The consolidated `history-options.yml` job builds once and runs normal and fault comparisons against separate databases. Only the fault-mode History process receives `HISTORY_FAULT_DIR`. The disposable overlay selects a loopback destination from the existing History connection pool after routing, only for the passive version receiver. No retry policy or transport is replaced. Sender receipts capture the result of the complete production client call. Each result and wire count must be observed **before** issuing a no-op option replay.

Run `52068542860`, job `160997764816`, passed at `8cbbf91c214405ad6e39f5f3b22033ab7f54e822` against pinned Go `6f1263af` on 2026-12-27. Artifact `17959837586` (`history-options-client-retries`, three days), SHA-256 `aa859a1429b3e4366ca43a4e96950761ff86621cc21fdb59338a8637e627d34a`. Normal and fault runs compared 16 and 20 option RPCs respectively per implementation. Both fault traces had three logical sends and six wire attempts:

- Revision 17: drop attempts 1 and 2 before forwarding. The production client exhausted its two-attempt budget, recorded one error, and did not mark this revision successful. The workflow pin persisted.
- A new pin at 17: forward attempt 3, lose its acknowledgment after History commits, then forward automatic retry 4. The sender recorded success and History delivered only one event. Further pins at 17 and 16 caused no sends.
- Revision 18: drop attempt 5 before forwarding, then deliver automatic retry 6. A further pin at 18 caused no send.

All six fault readbacks verified six persisted pins and exactly the two deterministic receiver IDs from the earlier probe, including direct duplicate replays. Rust restart and Go takeover verified PIDs `23119 → 23230 → 23271`. These results concern transient connection loss, not system resource exhaustion, deployment-worker processing or multi-host failover.

## Earlier application-only probe (superseded at `9f505629`)

`history-options.yml` runs the normal and fault paths independently. Each job compares pinned Go with Rust History using Go Frontend, Matching and Worker, fresh PostgreSQL databases and an unpolled version workflow. The normal job retains the original History client. In the fault job the disposable build redirects only `temporal-sys-worker-deployment-version:fleet:member` reactivation sends to an ephemeral loopback gRPC listener. The Go overlay and Rust build fragment record outcomes after the sender cache decision. Neither source tree needs production fault hooks.

The proxy closes the actual accepted TCP connection, not a synthetic error response. Six newly pinned workflows use distinct queues with Go Matching reporting DRAINED revisions 17, 17, 17, 17, 16 and 18. Each pin is immediately replayed as an unchanged update. A no-op update is **not** a signal retry. A later changed pin is the retry opportunity.

1. Drop revision 17 before forwarding. Expect a sender error, committed pin and no signal.
2. Forward revision 17 to real History; close only after History returns success. Expect a sender error and one delivered event.
3. Forward 17 again, now returning success. The same request ID must not produce a second event.
4. A subsequent 17 and older 16 must produce no outbound sends. Revision 18 must go through and deliver a second event.

Read the persisted pins and receiver request IDs before replaying both IDs directly at each readback (initial, same-side restart, Go takeover). Compare ordered delivered events, sender receipts, direct RPC statuses and proxy attempts. The fault job tests the application-level cache and duplicate handling, not automatic retry policies in the production client stack, or how a deployment worker processes the signal. The proxy replaces that client hop; the receiver is real History.

## Verified on Actions, 2026-12-27

Run `52064958659` at `9f5056299357c36264c04aeaef86488bc7e04f76` passed both jobs against Go `6f1263af`. Normal job `160986340713` compared 16 updates per side (artifact `17959083645`). Fault job `160986340184` compared 20 updates per side (artifact `17958854108`, SHA-256 `663568c36ee96fc9a02d5a7bddf366e22c63d5d868cf751ab7b6685a47fe61c5`). Three-day artifact retention.

Both sides recorded exactly `17 error`, `17 error`, `17 ok`, `18 ok`. Only the first send was not forwarded; the first two connections were closed without a reply. All six fault readbacks saw six persisted pins and exactly the signal IDs `cce1b97e-438b-511f-be87-6fc4452658e6` and `55b521a2-76a8-55d4-8d91-dae36642f8d0` in that order. The Rust restart and Go takeover verified PIDs `21764 → 21876 → 21918`. No production behavior change was needed for these cases.
