# Lost signal response after commit across Frontend handover

[Actions 52979373574](https://github.com/auenkr/temporal-rs/actions/runs/52979373574) passed at 222e7a106 from 5898a8888. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/52979373574/artifacts/18337189388) contains relay events, confirmation markers, ledgers and timing summaries. To reproduce, select commit_loss alone in Frontend rolling network.

The [earlier reset fixture](frontend-rolling-reset.md) reset at response headers without confirming commit. The [start fixture](frontend-start.md) covered start and signal-with-start. This test covers ordinary SignalWorkflowExecution on a running workflow across two different Frontend processes.

Four alternating pairs ran at eight starts per second with independent stores, pinned Go backends, production release Rust and 5 ms of network delay each way. For slots 56 and 296, the relay held the original response headers on a dedicated connection. After routing switched, the replacement read the workflow's History and found exactly one release signal. Only then did a marker allow the relay to reset the original connection. The caller received Unavailable and retried the same request through the replacement within five seconds. A scheduled replay followed 1.5 seconds later.

All 16 cases preserved workflow, run and request IDs across the initial send, replacement retry and replay. The relay checked that the History observation fell between withholding the response and resetting the socket. Every completed history retained signal event 5, the same event observed before retry, with one signal, one timer started and fired, and one successful completion. All 3,840 workflows returned the expected result and passed visibility reconciliation. No lost or duplicate signals. Maximum launch lag was 2 ms.

## Milliseconds from reset to replacement acknowledgement

| Pair | Go to Go | Go to Rust | Go control rollback | Rust to Go |
| --- | --- | --- | --- | --- |
| A | 17.585 | 17.073 | 17.571 | 16.985 |
| B | 17.325 | 16.923 | 17.381 | 17.522 |
| C | 17.574 | 17.328 | 20.076 | 17.403 |
| D | 17.827 | 16.834 | 17.137 | 17.555 |

The original headers were held for 1.004–1.025 seconds before reset. Each target required one explicit retry. The separate additional-sends and fixture-retries summary excludes these targets and was zero throughout. This verifies persistence through Frontend replacement and workflow completion on one isolated runner. History and PostgreSQL stayed online. Crash recovery of the storage layer and automatic SDK retries remain outside this test.
