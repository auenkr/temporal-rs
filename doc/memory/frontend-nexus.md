# Frontend Nexus parity — 2026-12-26

Base `e4a77e11c`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
Only Frontend changes implementation. History, Matching and Worker stay Go.

## Public gRPC

Actions `evals.yml` 51995163327 passed on `0bb6104e1a422ffa83db2dbf5fb74ce3cef087d3`
with `scenario=frontend_nexus frontend=rust history=go matching=go worker=go iterations=1`.
The standard evals runner uses `127.0.0.1:7233`. Both sides produced listener
proofs before and after the run and identical status sets for 13 methods:
endpoint create/get/list/update/delete and standalone start/describe/poll/
request-cancel/terminate/list/count/delete. Checks include duplicate name,
stale version, deleted reads, idempotent start, pending cancellation without a
worker, typed termination and indexed visibility. No gRPC server change needed.
Run 51993821672 showed an incidental SDK PollNexusTaskQueue cancellation on
shutdown; retain raw client traces but compare only endpoint and execution RPCs.
The client overlay and proof scripts come from M5 `599b071fb`.

## HTTP (separate from gRPC traces)

Run 51992108246 exposed Rust accepting invalid request timeouts and malformed
links, missing query tokens and outlasting a 3s caller deadline where Go gave
HTTP 520 upstream timeout for a 100ms request without a worker. Rust now checks
links before timeout, parses ms/s/m and bounds Matching dispatch, supports
query tokens with header precedence, and validates callback timestamps.
Use query/header for tokens containing slashes: Go returned 404 for an encoded
slash in the legacy path.

Actions `namespace-smoke.yml nexus_history=true keep_go_history=true` passed
51995166295 on `0bb6104e1a422ffa83db2dbf5fb74ce3cef087d3` and with
`nexus_chasm=true` passed 51994521077 on `bacf2103fb3ccb80ce1e526bc9cd50a1b3847981`
(same server and HTTP fixture). Each compared 16 validation and 14 worker cases
on port 7243 and Go reloaded workflow and standalone outcomes after callbacks.
Run 51993825889 failed during Go setup on an endpoint registry cache miss;
the disposable fixture forces refresh on read on both sides. This does not
prove default cache convergence, cross-cluster forwarding, TLS or auth parity.
