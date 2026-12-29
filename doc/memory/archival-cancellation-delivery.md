# Delivery to History during enabled archive cancellation

The [mocked comparison](enabled-archive-cancellation.md) stopped at the
Frontend client boundary. This [manual workflow](../../.github/workflows/archive-delivery.yml)
adds a second loopback gRPC hop to a separate [Go History receiver](../../evals/archive-routing/receiver.go.txt)
using the pinned HistoryService schema. The [Go Frontend test](../../evals/archive-routing/delivery.go.txt)
records attempts at a grpc-go unary client interceptor. The
[Rust Frontend test](../../rust/evals/archive-routing/delivery.rs) records
entry to an adapter that forwards through the generated tonic client.
The receiver records each RPC when its service method starts.

The same [public gRPC caller](../../evals/archive-routing/cancel-client.go.txt)
drives each Frontend. The runner substitutes the case name as workflow ID
so each hop can attribute a request to skip, cancel or complete. The
explicit run ID stays fixed. Only the downstream receiver writes the
cancellation marker, after entry to GetMutableState for cancel. The
caller verifies its own cancellation and gRPC Canceled with no response.
It leaves 1,700 ms before the next control, longer than the 1,200 ms
probe delay. Both positive controls require event 7, live-next and
archived=false. The skip control bypasses the probe. The complete
control waits for it and then reads live history.

The fixture uses real transports and public handlers on disposable
runners. It omits production membership, routing wrappers, retries,
interceptor chains and storage. Receiver counts measure method entry,
not network packets or frames. Cancellation during storage I/O and
late cancellation after the live call starts remain outside this test.

## Verified delivery

[Run 52543278857](https://github.com/auenkr/temporal-rs/actions/runs/52543278857)
at `8dec29940c428d1a9a74a6be2fd292df843aac4d` passed both jobs.
The columns count calls across one skip, one canceled and one complete
request for each Frontend.

| Method and case | [Go attempts](https://github.com/auenkr/temporal-rs/actions/runs/52543278857/job/162566327512) | [Rust attempts](https://github.com/auenkr/temporal-rs/actions/runs/52543278857/job/162566327823) | Received per arm |
| --- | --- | --- | --- |
| Live history, skip | 1 | 1 | 1 |
| Mutable state, cancel | 1 | 1 | 1 |
| Live history, cancel | 1 | 0 | 0 |
| Mutable state, complete | 1 | 1 | 1 |
| Live history, complete | 1 | 1 | 1 |

Both callers received Canceled. Both receivers observed context cancellation
inside the delayed probe before it completed. Go attempted live History
with a canceled context. That attempt never reached the downstream method
in this run. Rust made no such attempt. Both receiver logs matched the
same six ordered entries including probe stop and control completion.
The extra Go client invocation did not cause additional remote handler
work here. No production change is indicated.

Seven-day artifacts with client and receiver logs

* [Go 18152669663](https://github.com/auenkr/temporal-rs/actions/runs/52543278857/artifacts/18152669663)
  SHA-256 `1c905f57ff02b1452e65af858b6b485e331042f6931d7810a4f9d5bf9b876b30`
* [Rust 18152943312](https://github.com/auenkr/temporal-rs/actions/runs/52543278857/artifacts/18152943312)
  SHA-256 `72e629228cbf83f165f0bf5d5d8e805708f068f1468f1b6d941e7d51d830ff27`

[Initial run 52542792945](https://github.com/auenkr/temporal-rs/actions/runs/52542792945)
failed compilation before any requests. The pinned Go History server
requires GetWorkflowExecutionHistoryResponseWithRaw, while its client
returns GetWorkflowExecutionHistoryResponse. The receiver correction
uses the shared response field. On `ebd4efa45` take `7b6a8ee86`,
`3fb80da89` and this note. Skip temporary triggers and restorations.
The workflow is manual-only.
