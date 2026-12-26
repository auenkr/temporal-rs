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

## Default registry and authorized forwarding follow-up

`t3/codex-frontend-nexus-cache` removes the forced refresh above. Pinned Go
versus only Rust Frontend, Actions `namespace-smoke.yml`:

- `0c39ea03f46cd7a20ee1bdf728b3931fc81394eb`, 51999106238,
  `nexus_history=true keep_go_history=true` (default HSM); 51996760820 on
  `c4760102dc1dd274d7954d03329bfc44547a42dd` also set `nexus_chasm=true`.
  Both passed. A deliberately invalid timeout distinguishes a resolved worker
  target (400 invalid timeout) from an external target (400 invalid target)
  and a deleted endpoint (404). Each side observed create, worker → external
  → worker updates on the same ID, real dispatch, and deletion. All four
  probes converged on first read in these runs, not a latency guarantee.
  Go caches via Matching and Rust reads persistence by ID. Standalone HTTP
  setup retries only a named endpoint miss for up to 30s with unchanged IDs.
  Both runs matched 16 validation and 14 worker cases plus Go durable rereads.
- `0c39ea03f46cd7a20ee1bdf728b3931fc81394eb`, 51998077307,
  `global_restore=true nexus_tls=true keep_go_history=true` selects only
  `peers=go`. Both Frontends change together after the all-Go baseline.
  Versions 2 and 11 each matched 13 responses: wrong server name, disabled
  forwarding, denied bearer (403), and ten authorized dispatches over one
  mTLS connection per destination. The gateway checks the certificate and
  a per-process bearer value. This is gateway authorization, not a test of
  Temporal JWT claims or audience validation. HTTP/1.1 and HTTP/2, rotation
  and forwarded callback comparisons ran in the same job.

Security-relevant difference: 51997314124 stopped on the Go control because
its default worker headers included `authorization`. Rust always strips it.
Do not assume Go strips caller credentials. The TLS fixture explicitly adds
`authorization` to `frontend.nexusRequestHeadersBlacklist` on both clusters
and asserts absence at the worker while the gateway still checks it. No Rust
change was needed under this policy; default worker header parity remains open.
