# Caller cancellation during an enabled archive probe

## Separate disabled-read findings

* [Payload parity](disabled-archive-routing.md) covers 24 mocked cases
  per handler. The live response determined the result. Returning a
  DeadlineExceeded probe error left the caller's budget intact.
* [Caller deadline](disabled-archive-deadline.md) used real gRPC and
  a delayed probe. At 500 ms without skip, Go's caller expired while
  Rust's caller received live history. Both skip controls and both long
  calls succeeded. Keep Rust's disabled-read short circuit. Matching
  successful payloads does not imply matching completion under a deadline.

Neither test explicitly canceled a caller during an enabled probe.
The [public token transfer](sdk-archive-history-token.md) tested reads
after retention without a canceled request.

## Enabled reads with explicit cancellation

The [manual workflow](../../.github/workflows/archive-cancel.yml) uses
the same [Go gRPC client](../../evals/archive-routing/cancel-client.go.txt)
against two loopback WorkflowService handlers with enabled archive reads,
a valid run ID and mocked History dependencies. Each request has a
five-second safety deadline. The client first checks a skip request and
rejects any existing probe marker. It then cancels a non-skip request
only after the delayed GetMutableState mock writes the marker. The
client requires context.Canceled, gRPC Canceled and no response.

After cancellation the client waits 1,700 ms, longer than the 1,200 ms
probe delay, then sends an uncanceled non-skip control. Both controls
require a successful live reply with event 7, token live-next and
archived=false. [Go](../../evals/archive-routing/cancel.go.txt) records
the probe context and the context of each live History attempt.
[Rust](../../rust/evals/archive-routing/cancel.rs) records destruction
of the pending probe future separately from completion and checks
the ordered live requests. A 20-second process bound limits each client.

## Results

[Run 52541142438](https://github.com/auenkr/temporal-rs/actions/runs/52541142438)
at `11c3c534719207b586d52e68259b86ac9f3d1f4e` passed both jobs.

| Observation | [Go](https://github.com/auenkr/temporal-rs/actions/runs/52541142438/job/162558970449) | [Rust](https://github.com/auenkr/temporal-rs/actions/runs/52541142438/job/162558971134) |
| --- | --- | --- |
| Caller during probe | Canceled, no reply | Canceled, no reply |
| Probe sequence | Canceled context, ready | Dropped pending future, ready |
| Live History client calls | Skip, canceled context, complete | Skip, complete |
| Both controls | OK | OK |

Go's [probe](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/service/frontend/workflow_handler.go#L7099-L7118)
treats cancellation as a negative archive indication. The handler then
invoked the live client with the canceled context. Rust dropped the
[awaited probe](../../rust/crates/temporal-frontend/src/workflow_handler/histories/archived.rs#L28-L49)
before the delay completed. No follow-up live client call appeared for
that request. Preserve the Rust behavior. No public cancellation mismatch
or reason to change production code was found.

These are downstream client-method observations. They do not establish
that Go sent an RPC to a remote History server or that remote work stops
when Rust drops a future. This exercise covers probe cancellation, not
cancellation during archive I/O. The enabled probe returned state on the
control path, so no archive files were needed.

Seven-day artifacts and SHA-256 digests

* [Go 18152991509](https://github.com/auenkr/temporal-rs/actions/runs/52541142438/artifacts/18152991509)
  `9ea66c888b61a136477c81924081e8d8cf51d324d8ad7ff02e792e306d9b2201`
* [Rust 18151878592](https://github.com/auenkr/temporal-rs/actions/runs/52541142438/artifacts/18151878592)
  `2659064d6c66eaa950a3b07db430771182309056f001bfa757475cc156b991d3`

On `fb6cb08c5` take `4829d15c4` and this note. Skip the temporary trigger
and restoration commits. The final workflow is manual-only.
