# History reactivation under transport failure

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
