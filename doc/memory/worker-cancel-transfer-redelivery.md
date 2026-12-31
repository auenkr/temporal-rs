# In-flight cancellation transfer redelivery across History crashes

[Focused Actions 52912643114](https://github.com/auenkr/temporal-rs/actions/runs/52912643114) passed at `dbbff049fb296c2ad78224f98e018d8ee731330d` above `16c303bcf479`. Dispatch `worker-query-ledger.yml` with `redeliver=true`. Actions built instrumented Go and Rust History in its disposable checkout and bypassed clean binary reuse. Go Frontend, Matching and the SDK poller stayed up.

[Transfer probes](../../evals/worker/testdata/receipt_transfer.py) record successful target RPC returns before the source acknowledgment. The first History process is held there. The [fixture](../../evals/worker/testdata/history_receipt_test.go) reads one initiation and zero acknowledgments and verifies the committed target event. It kills History, removes the hold, starts the other implementation and verifies its executable and PID. The new process must independently record the identical transfer task ID, initiation ID, request ID and target run under the same source run. The markers observe delivery only. Recovery uses the persisted transfer.

| History PIDs | Task | Request ID | Workflow credit |
|---|---:|---|---:|
| Go 26695 → Rust 26995 | 1048590 | 58fb136f-dad4-4317-8b9b-b624ae4dcaa7 | 1 |
| Rust 26995 → Go 27136 | 2097178 | f3d16531-faf0-4e8e-bb0e-cae03653f76e | 1 |
| Go 27136 → Rust 27382 | 3145760 | ba7774ef-10cb-4aa7-9702-2d19c65852ec | 0 |
| Rust 27382 → Go 27523 | 4194317 | 50d64559-83d5-419a-bb93-6dcac29f4caf | 0 |

Every source retained just one initiation (event 5) and gained exactly one acknowledgment referring to it. The target retained one protobuf-equal winning request across replacement. In the first two cases it identified the exact source run and event 5. In the last two cases an independent caller had already canceled and closed the target. Its identity remained intact with no external origin. Both successful deliveries then represented no-ops. Credit is inferred from the unique verified target event, never from RPC or acknowledgment counts.

This differs from the [fresh retry comparison](worker-history-receipt-swap.md), which issued new commands after a clean swap. This experiment establishes redelivery across two processes without proving an exact network send count. It covers external workflow commands only. The [direct batch receipt limitation](worker-cancellation-receipt.md) and strict batch count gate remain unchanged.
