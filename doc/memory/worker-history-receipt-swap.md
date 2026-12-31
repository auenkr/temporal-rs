# Workflow cancellation attribution across live History replacement

[Focused Actions 52912025197](https://github.com/auenkr/temporal-rs/actions/runs/52912025197) passed at `0d249650fe2c8b98ef6797ad9251be7b7871f4ae` above `5202b23e1`. Dispatch `worker-query-ledger.yml` with `receipt=true`. The [fixture](../../evals/worker/testdata/history_receipt_test.go) verified History executable paths and PIDs on the runner. Go Frontend, Matching and the Go SDK workflow poller stayed up. Only History was stopped and replaced against the same PostgreSQL store.

| History processes | Source run | Winning target run | Initiating event |
|---|---|---|---:|
| Go 9756 to Rust 9911 | 01a2caad-3b4b-7394-9048-d9c133f11108 | 01a2caad-3b25-778f-9884-dfb24b3c6d42 | 5 |
| Rust 9911 to Go 10015 | afe56514-e7f5-43e5-9f7b-78114f38c48b | d78fad13-84b1-4c20-8b27-8a9566cfcf64 | 5 |

In each fresh namespace an independent caller canceled the second exact target and waited for closure. The source workflow then requested external cancellation of both runs. Only the first target recorded the source workflow ID, run ID and first initiation event. That source event identified the exact first target ID and run. The other target retained the direct caller identity and no external origin.

After both acknowledgments and a completed workflow task, the fixture swapped History. A direct caller retried the first target. A signal released the same source workflow to issue two more cancellation commands. Four external acknowledgments per direction yielded one attributable winning request. Both targets retained exactly one request and one canceled close. The complete winning request events remained protobuf-equal across restart and retries. The second direction created new events under Rust History before Go reread them.

This establishes same-namespace attribution for a known workflow run through public histories. The competing caller won before the workflow issued its command. The retry used fresh commands after a clean restart, not redelivery of an in-flight transfer. The test does not authenticate an arbitrary source as an authorized batch workflow. Direct batch activities still lack a [server-recorded source](worker-cancellation-receipt.md). No change to runtime, public APIs or [strict batch counts](worker-batch-count-parity.md).
