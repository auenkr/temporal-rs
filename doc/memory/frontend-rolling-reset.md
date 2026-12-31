# In-flight signal resets during Frontend rollout

[Focused Actions run 52975353696](https://github.com/auenkr/temporal-rs/actions/runs/52975353696) passed on 8ee6bd6a8 from 2b2e3db64. [Artifact](https://github.com/auenkr/temporal-rs/actions/runs/52975353696/artifacts/18335836431) includes the relay log, ledgers and per-arm summaries. Select reset alone in Frontend rolling network to repeat. The first observer attempt (52973144785) stopped after its first arm because the pinned SDK defaults to gzip. The corrected relay decodes a copy of each small single-frame gRPC request and forwards the original bytes.

Four alternating pairs used the [network fixture](frontend-rolling-network.md) with pinned Go and release Rust, fresh stores, 5 ms each way and eight starts per second. About 450 ms after each switch, the namespace relay targeted the first signal of launch slots 68 and 308. On seeing the matching HTTP/2 stream's first response HEADERS, it aborted the SDK-facing TCP socket with zero linger before forwarding the headers. The relay verified a new client source port on retransmission. The reset timing creates an uncertain client outcome. Headers alone do not prove when History committed.

All 3,840 workflows completed and passed result, history and visibility reconciliation. Zero terminal errors, zero lost signals, zero duplicate signals. Each targeted request and its scheduled replay retained the same request ID, workflow ID and run ID. Maximum launch lag was 1 ms.

## Reset to successful acknowledgement in milliseconds

| Pair | Upgrade to Go | Upgrade to Rust | Rollback from Go | Rollback from Rust |
| --- | --- | --- | --- | --- |
| A | 39.777 | 37.261 | 36.999 | 36.922 |
| B | 37.057 | 36.960 | 36.984 | 36.985 |
| C | 37.369 | 37.150 | 37.006 | 36.927 |
| D | 37.584 | 37.133 | 37.140 | 37.298 |

The first retry reached the relay 26.178–26.618 ms after reset. All 16 targeted calls returned an error to the fixture and succeeded on one explicit same-ID retry within the original five-second budget. The raw SDK WorkflowService calls showed no additional automatic resend at the relay for these targets. Across 7,680 logical signal and replay calls, the relay saw 16 extra sends. The fixture recorded 11 explicit retries in control arms and 10 in Rust arms. Five retries involved calls with only one observable send, consistent with a shared socket failing before delivery. The relay cannot count SDK attempts that never transmitted a message or distinguish all internal retry paths.

These are single-runner observations with two targeted resets per arm and Go on both rollback endpoints. The fixture uses plaintext HTTP/2, a shared connection and small messages. It does not measure production recovery, independent hosts, or unaided automatic recovery by arbitrary SDK clients.
