# Workflow callback sender loss after target commit

The [manual comparison](../../.github/workflows/history-nexus-lost-ack.yml) exercises a successful workflow-close callback over verified loopback HTTPS. The target History replacement finishes before this operation is completed. The fault affects only the independent sender History process. The [graceful backoff fixture](history-nexus-sender-swap.md) remains a separate mode.

## Commit boundary

The [relay](../../evals/internal/scenarios/nexus_lost_ack.go) accepts only the expected operation token, callback token, success body and route. It forwards each native request once to the real Frontend. It holds the first verified 200 response without writing any status or body to the sender. Before SIGKILL the fixture reads target SQL and checks both current and explicit run outcomes. It requires sender SQL to show SCHEDULED with attempt 0, no failure or completion timestamp and no retry deadline. The sender response ledger must be unchanged and its request must still be connected.

The fixture verifies the sender listener and executable, kills and reaps the original process, checks SIGKILL and observes the held connection close. It confirms unchanged sender state and target SQL before starting the replacement. The relay forwards the duplicate and passes through the real response. There is no fixture retry. The successor must have a distinct PID and serve the original sender database. The Go companion continues to serve Frontend, Matching and Worker. The sender and target have separate PostgreSQL instances.

## Interpretation

Two HTTP submissions can correspond to one recorded sender attempt. The first process dies before recording its successful HTTP response. The second process can see a duplicate rejection even when the target has already succeeded. Check the target operation and sender callback separately. This probe covers a workflow success outcome with an immediate duplicate after recovery. It does not establish exactly-once network delivery, cover update callbacks or test a failure before target commit.

## Verified outcomes

[Actions 52605936932](https://github.com/auenkr/temporal-rs/actions/runs/52605936932) passed on 9870561b4b47960408641f83dad801cb221bf7fc with pinned Go 6f1263af4e13f70502187053004d4680d582e043. The incremental evaluation is ba29f6adc above 0435f73ff. Skip temporary trigger and restoration. No runtime edits.

| Target Frontend | Job | Artifact | SHA-256 |
| --- | --- | --- | --- |
| Go | 162783538349 | 18182172382 | c570f63d443111dd6af9203109947748042950043089a31cee0b9b5ae01484e5 |
| Rust | 162783537894 | 18182965089 | 930b389b614c7198d17606aa92eb14bfef1bd3db12ca7390053831bb73f1eb5a |

Each Frontend ran the following pairs. These are eight cases in total.

| Sender History | Target History |
| --- | --- |
| Go → Go | Go → Go |
| Rust → Go | Rust → Go |
| Go → Rust | Rust → Rust |
| Rust → Rust | Go → Rust |

**Target outcome.** All eight operations succeeded before the kill. Each advanced from database version 3 to 4 and transition count 2 to 3. Every native duplicate returned HTTP 400 without a retryability header. Full target snapshots stayed unchanged through duplicate handling and cold Go readback. The explicit and current run both returned the original result.

**Sender outcome.** Each successor made one automatic redelivery. SQL and Describe agreed on FAILED, attempt 1, with a failure and no next retry. The recorded response was the duplicate 400 only. All Rust cases matched the pinned Go control on these checks. Both certificate cleanup steps passed.
