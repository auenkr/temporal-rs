# Workflow-issued cancellation of eleven frozen query members

[Focused Actions 52914803254](https://github.com/auenkr/temporal-rs/actions/runs/52914803254) passed at `f6e7d1110237b198d6443050eea2bd7d293ddcb9` above `c113662b3`. Dispatch `worker-query-ledger.yml` with `query_source=true`. The [prototype](../../evals/worker/testdata/query_source_test.go) uses public APIs and unmodified servers. Attribution is computed by the eval from winning events. It is not a StartBatchOperation result or a change to the [strict production count check](worker-batch-count-parity.md).

| History replacement | Source SDK Worker PIDs | Independent member | Acknowledgments | Verified credits |
|---|---|---|---:|---:|
| Go to Rust | 10582 → 10677 | None | 11 | 11/11 |
| Rust to Go | 10704 → 10819 | None | 11 | 11/11 |
| Go to Rust | 10826 → 10944 | Last | 11 | 10/11 |
| Rust to Go | 10951 → 11066 | Last | 11 | 10/11 |

Visibility pages of two select eleven running workflow/run pairs. The source workflow persists the exact order in its start input and issues external cancellation commands sequentially. After three acknowledgments and a completed workflow task, the fixture kills the source SDK Worker and swaps History. It reloads and compares the entire input while only eight query members remain running. In competing cases a direct caller closes the last member before the replacement starts. A second SDK Worker replays the source and continues on signal. Both PIDs appear as workflow task completion identities in the source history.

Every source recorded eleven unique initiation events with distinct corresponding acknowledgments. Each member had exactly one cancellation request and one canceled close. Credit requires the winning request to identify the known source workflow and run and the initiating event for that exact target pair. The independent winner retained its own identity and no external origin. An excluded workflow received no request. Acknowledgments alone would overcount both competing cases.

Both source processes ran the Go SDK. The language change was in History. This is a bounded, stable listing and a deliberate pause between commands. It does not establish query snapshot isolation, large-manifest handling, production batch workflow compatibility or authenticated assignment of arbitrary source workflows. See [in-flight transfer redelivery](worker-cancel-transfer-redelivery.md) for a separate crash window.
