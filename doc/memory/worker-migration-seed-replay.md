# Seed replay on receiving Workers and Matching

Base `b02a5258d` and Go `6f1263af4e13f70502187053004d4680d582e043`. The eleven queue payloads in `evals/worker/testdata/seed-replay` come from [producer run 53041265763](https://github.com/auenkr/temporal-rs/actions/runs/53041265763/artifacts/18360379416), under `worker-global-live/rust`. Use numeric message IDs 6 through 10 for the interrupted Go → Go recovery and 21 through 26 for the lost-ack Go → Go recovery. The directory name identifies the enclosing fixture. The filenames identify the actual producer pair. See `worker-migration-scoped-seed.md` for the injected faults.

The `seed-replay.yml` workflow restores source task IDs from filenames and maps the source namespace to a global test namespace. Pinned Go uses one mocked Admin fetch per task in `handleReplicationTasks`. Rust uses an in-memory source with a namespace creation followed by the recovered batch and checks the cursor on the next fetch. Both capture the Matching requests without optional event metadata. The workflow compares the encoded requests byte for byte before passing each implementation's requests to its own live Matching RPC endpoint with a fresh local namespace per sequence. Only the destination namespace ID changes at this boundary.

The live phase starts Matching, Go History and Go Frontend on disposable PostgreSQL databases. No Worker service runs there. This separates global admission from storage effects and does not test network transport between clusters, Go batch cursors, or global outbound replication. The payloads contain only a hybrid logical clock. Do not extrapolate to version-set revival or deployment merges.

[Focused run 53042871260](https://github.com/auenkr/temporal-rs/actions/runs/53042871260) passed on `bcbf5e78c`. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53042871260/artifacts/18362426825) contains paired requests, per-step traces, service logs and the runner formatting patch applied afterward. All eleven request pairs were byte-identical. Both implementations returned success on every apply and ended with five rows and zero queue type 1 messages in the isolated databases.

| Input | Final SQL versions A through E | D clock (wall, logical, cluster) |
| --- | --- | --- |
| ABCDE | 1, 1, 1, 1, 1 | 103, 4, 1 |
| ABCDDE | 1, 1, 1, 2, 1 | 103, 4, 1 |

The second D preserved the entire user-data protobuf while moving both PostgreSQL and Matching cache versions from 1 to 2. E still applied at version 1 with clock (104, 5, 1). A duplicate suppression check based on payload equality would diverge from pinned Go. No runtime correction was needed.

## Batch interruption and mixed Worker restart

The follow-up from `74ab362b8` uses the five distinct messages 6–10. `seed_admin_test.go` invokes the pinned Go Frontend `GetNamespaceReplicationMessages` with a mocked namespace queue. It records request and response protobufs for four fetches and checks queue reads and the single acknowledgment write. Both Worker processors must issue those exact request fields in order. A fresh processor always sends −1 for both last retrieved and last processed. The source resolves that sentinel using the stored acknowledgment for `standby`.

| Fetch | Both request cursors | Source reads after | Delivered | Source ack after fetch |
| --- | --- | --- | --- | --- |
| Initial | −1 | 5 | ABCD at boundary or ABCDE mid-batch | 5 |
| First restart | −1 | 5 | ABCDE | 5 |
| Next poll | 10 | 10 | empty | 10 |
| Second restart | −1 | 10 | empty | 10 |

At the boundary the processor completes through D and holds 9 in memory. It is discarded before another fetch. Mid-batch the test interrupts at the Matching call for E before accepting it, using a caught test panic in Go and dropping the pending poll in Rust. The incomplete batch leaves the local cursor at −1. Both paths capture exactly four successful requests before restart. The follow-up fetch after processing E carries 10 and advances the source acknowledgment. The final fresh processor sees no more work.

The mixed replay joins the first four captured requests from one Worker with the restarted five from the other. Each direction runs on both live Matching implementations, keeping one owner and namespace throughout each sequence. This exercises processor replacement and live application in separate stages. It does not kill a server process, persist the source ack to SQL, or switch Matching binaries mid-sequence.

[Focused run 53043940239](https://github.com/auenkr/temporal-rs/actions/runs/53043940239) passed on `dff6ed433` with [transcripts and traces](https://github.com/auenkr/temporal-rs/actions/runs/53043940239/artifacts/18361808525). All 18 batch request pairs matched byte for byte. The 47 trace lines per Matching implementation agreed, including the 11 previous control deliveries. Both stop points and both Worker directions yielded `ABCDABCDE` and five final SQL rows with versions `2,2,2,2,1`. Cache versions agreed after each delivery, full clock-only payloads stayed unchanged, and there were zero queue type 1 messages on the local targets. No scoped runtime discrepancy was found. The branch includes the runner formatting patch and the workflow is manual again.
