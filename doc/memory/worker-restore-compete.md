# Competing Go and Rust restore Workers

[Actions 52574111814, job 162673603437](https://github.com/auenkr/temporal-rs/actions/runs/52574111814/job/162673603437) passed TestRestoreLive in 8.53 seconds at fce87d52e2c63a2cc73168632e351049919fad32 over 309673d5e. Artifact restore-live 18168556130 holds the checkpoint rows, tokens, refresh acknowledgments, DLQ histories and logs. Use the manual compete option. The route-go subdirectory identifies the first process. Both languages ran together.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 supplied Frontend, History, Matching and the scoped Go Worker. Rust ran on separate localhost Worker ports 7249 and 6949 with existing per-host placement. Matching reported both restore-go-33257@evals-restore-control (Go PID 33257) and temporal-system@runnervmdxvd2 (Rust PID 33279) on default-worker-tq workflow and activity polls and temporal-sys-dlq-activity-tq activity polls.

| Namespace | Scoped run | Simultaneous SQL heartbeat | Refresh owner | Completion owner |
| --- | --- | --- | --- | --- |
| evals-restore-target | 01a2c2dc-9546-7a8a-b088-76538a4c9fc6 | 1/3 | Go | Rust |
| evals-restore-second | 01a2c2dc-954d-758b-b503-748ecbac22e7 | 2/5 | Rust | Rust |

Both tokens were 170 bytes with different contents. USE_EXISTING resubmissions during the barriers returned the original run IDs. Both histories showed one refresh and one completion on attempt one. Each successful Admin refresh created an exclusive run-ID file. All eight matched the seeded workflow IDs and the PID that owned the corresponding checkpoint. Each implementation rejected one crossed restore ID with NamespaceRestoreStopped. The excluded namespace and original system jobs remained unchanged.

The runner disabled eager execution and allowed one default activity slot per Worker to force distinct owners. After the five-execution job finished, Go handled the invalid DLQ workflow and dedicated read, Rust handled the default read, and the remaining checkpoint was unchanged. Both SQL rows drained after release. Two more bounded probe rounds showed each language handled each probe type, with expected nonretryable errors and no DLQ mutations.

This demonstrates two processes on one runner and a controlled slot limit. It does not establish production fairness, separate-machine failure behavior or exactly-once effects after an acknowledgment loss. Stock startup and scanner sources are unchanged. Single-host options remain available. Take the cumulative branch delta over 309673d5e for manual-only dispatch. The final Go fixture matches runner-formatted blob cd3fc73.
