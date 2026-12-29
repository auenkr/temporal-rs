# Native Temporal workflow callback retry after a headerless 503

The [manual comparison](../../.github/workflows/history-nexus-automatic.yml) adds a separate success operation to each [continuous TLS](history-nexus-continuous.md) pair. Unlike the [explicit replay](history-nexus-stopped.md), only a pinned Go Temporal workflow completion callback sends this operation's result. The workflow runs on a separate loopback Temporal cluster at 127.0.0.2 with its own databases. The public target stays at https://127.0.0.1:7243. Go 6f1263af4e13f70502187053004d4680d582e043 supplies the sender for both Frontends.

The test starts the sender workflow once after reaping target History. Its completion callback carries the captured operation URL and callback token. The workflow returns the same expected success payload as the original control. A [sender-only build overlay](../../evals/nexus/observe-sender.py) records HTTP status and retry-header count after the pinned HTTP call, requiring a verified TLS chain and the expected loopback host. It leaves the response body, error handling and scheduling untouched. The [fixture](../../evals/internal/scenarios/nexus_automatic.go) polls DescribeWorkflowExecution for sender state and never posts or retries this callback itself.

The sender uses a configured 15-second initial and maximum retry interval. Before starting the successor the fixture requires attempt 1 in BACKING_OFF with a failure and scheduled time, a verified 503 with zero Nexus-Request-Retryable headers, and an unchanged target SQL snapshot. It requires recovery before the scheduled retry and checks the unchanged target again. Attempt 2 must reach SUCCEEDED with no pending schedule or last failure. Only 503 followed by 200 may appear in the observer file. The target record must advance from version 3 to 4 and transition 2 to 3. Live and cold Go reads must match by explicit and current run, with cold SQL unchanged.

## Storage isolation

[Initial run 52591990824](https://github.com/auenkr/temporal-rs/actions/runs/52591990824) at 45014eb1811ed35d7798cc1c1374cff35af6502b observed the 503 and persisted backoff on both Frontends. Both jobs then failed with PostgreSQL “too many clients already” during target SQL reads, including cold readback on Rust Frontend. Separate databases on the same instance shared the connection limit. The correction gives the sender a dedicated PostgreSQL 17.5 container published only on 127.0.0.1:15432. Target checks continue on port 5432. The sender process and container are removed on shell exit.

## Verified result

[Corrected run 52594082553](https://github.com/auenkr/temporal-rs/actions/runs/52594082553) passed at 2deab1ab8cb89c783af2e99e13117ddc4c9fcdcb. Pick f3e8c7a82 and d9b51b4f5 above 52a2da5de, skipping the temporary triggers and restorations.

| Frontend | Job | Artifact | SHA-256 |
| --- | --- | --- | --- |
| Go | 162742793914 | 18177235603 | 582dd5972bc7e97ee37759e29f46d574ceb4f3039903ac10cac596bc48db00aa |
| Rust | 162742793197 | 18177270829 | cda8af10cf46af274f69c671b9f6138abdea505e8e9ed2bea91d85754407191a |

Each Frontend passed Go → Go, Rust → Go, Rust → Rust and Go → Rust History replacement. In all eight cases the native sender backed off after 503 without a retryability header and delivered 200 on its second attempt. Exactly one target transition persisted per operation. Both jobs passed cold readback, the existing TLS and sibling checks, and certificate cleanup. This covers a successful workflow result with one outage and a configured retry interval. It does not establish default retry timing, sender restart behavior, Rust sender parity, or failure and cancellation retries.
