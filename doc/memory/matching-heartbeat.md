# Matching worker heartbeat during restart

On `7b1a7a8f`, Actions 51955477740 counted four `Unknown` results for
`RecordWorkerHeartbeat` from Go Frontend during the Rust Matching backlog
restart window and none during Go Matching. The window labels concurrent
calls by start time. They do not establish the final outcome of a public RPC.

Use `evals.yml` with `matching_trace=true`, `scenario=matching_heartbeat`
and `iterations=3` for the controlled comparison. Actions 51961635222 on
`7eba8af84` passed with the following results for **each** implementation.

- Six steady calls per path (direct Matching and public Go Frontend) returned
  OK. Six pre-canceled calls per path returned Canceled, leaving the last
  successful heartbeat intact. Six wait-for-ready calls canceled with the
  listener down also returned Canceled.
- Three direct writes between NOT_SERVING observations on SIGTERM succeeded
  and `DescribeWorker` confirmed the new task queue. The fixture uses a
  three-second drain and an open health watch to control timing.
- After three SIGTERM and three SIGKILL exits, all six direct and six public
  probes returned Unavailable. The public probe has a two-second deadline
  and also accepts DeadlineExceeded. A new process lost the old in-memory
  registration. All six public retries succeeded with exact registry readback.
- Four internal recovery attempts per implementation recorded `Unknown` after
  Go service error conversion and `Unavailable` in gRPC OnFinish. Matching
  the request ID in `heartbeat-attempts.tsv` to `heartbeat-handler.tsv`
  distinguishes these retries from final handler errors. Some public calls
  fail before the generated Matching client is reached.

Broad replay 51959463543 on `e91a4bdb6` reversed the original direction.
Go Matching had 198 OK and two converted Unknown (both Unavailable at gRPC
completion), Rust Matching had 201 OK. A successful SDK workflow does not
prove each background heartbeat succeeded. The SDK interceptor observes only
workers using the instrumented client. The fixture does not test durable
leases, arbitrary in-flight cancellation after mutation, or Rust Frontend.

Correlated broad replay 51961637838 on `7eba8af84` passed. Go Matching
had 198 OK and two converted Unknown after the restart readiness probe.
Both request IDs (`15416-39`, `15416-40`) ended the Frontend handler with
`*serviceerror.Unavailable`. Rust Matching had 199 OK. Another ten Go and
11 Rust handler returns were Unavailable without a corresponding recorded
Matching attempt. The SDK interceptor recorded two Go and four Rust calls,
all OK, and cannot establish delivery of errors to other clients. The
controlled public probes above demonstrate that an outage can reach callers.
These results do not isolate a Rust Matching defect. No runtime change was made.
