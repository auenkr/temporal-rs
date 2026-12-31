# Closed cancellation evidence across live History swaps

[Focused Actions 52866593602](https://github.com/auenkr/temporal-rs/actions/runs/52866593602)
passed `TestLiveLedger` in 17.15 seconds on `f4ba6c14c071ee258d54c2d4bb966e69b48aada6`.
Run `worker-live-ledger.yml` without inputs once registered on the default branch.
The temporary staging push trigger was removed after verification. Launch the
compiled test from `evals` so the cluster finds `config/dynamicconfig.yaml`.
The first run (52864228914) failed before cluster startup from `cmd/evals`.

The [fixture](../../evals/worker/testdata/live_ledger_test.go) uses a real
PostgreSQL database and verifies the History executable through `/proc`.
Go PID 24881 handed off to Rust 25036 and then Go 25144. Each direction
uses its own namespace and an eval-only SQL manifest of eleven actual runs
plus a control. Three targets close before handover and two are credited.
The client closes its database connection, swaps History, reconnects and
loads the manifest. It reads the winning `CancelRequestId` and `CancelRequested`
from `executions.data` for the exact namespace, workflow and run. It reissues
all requests, including those already closed, and checks that winners survive.

| History | Saved | Missing third (`w10`) | Remaining | Total | Unrelated control |
| --- | ---: | ---: | ---: | ---: | ---: |
| Go to Rust | 2 | 1 | 8 | 11 | 0 |
| Rust to Go | 2 | 1 | 8 | 11 | 0 |

Each of the 24 histories had exactly one cancellation request and one canceled
close. A second accounting attempt added zero. Both control calls used the
same identity and reason with a different winning ID. Successful replay on a
closed control did not prove ownership.

This extends the [simulated ledger](worker-batch-ledger.md) with live storage
and History replacement. The Go coordinator issues explicit RPCs using the
same deterministic ID formula. It models an omitted commit and stays alive.
It does not replace the batch Worker, freeze a production visibility query,
or provide a supported Worker API for reading private SQL. Retention, event-only
rebuilds and shared request IDs can remove or invalidate this evidence. The
[query undercount](worker-batch-count-parity.md) remains open. Runtime and the
strict eleven-history gate are unchanged.
