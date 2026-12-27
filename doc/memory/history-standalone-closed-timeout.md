# Same-run cancellation versus StartToClose timeout

M2 handoff: take the delta from `92ecfb737` through `e20019752fcc31ff9258e2686a893cf66776b868` on `t3/history-closed-cancel-timeout` plus this note. Dispatch `history-closed-timeout.yml` for two independent pairs. Only original active History varies; the standby timer owner and remaining peers use Go `6f1263af4e13f70502187053004d4680d582e043`.

Actions 52129057722 passed all four jobs at e20019752. Each pair starts an eager attempt on v2 and replicates a cancel request at count 2 before divergent closes at count 3.

| Winner over loser | History | Job | Activity run |
| --- | --- | --- | --- |
| v11 canceled over v2 timeout | Go | 161191351155 | 01a2b81f-605f-7d72-96c9-e9d71d62f7a2 |
| v11 canceled over v2 timeout | Rust | 161191351327 | 01a2b81f-039c-7164-8700-465598570c24 |
| v12 timeout over v11 canceled | Go | 161191350856 | 01a2b81a-549c-78d9-b720-df8cf91831c9 |
| v12 timeout over v11 canceled | Rust | 161191351094 | 01a2b81d-ab1e-7d7d-ab62-c7a3ee92e882 |

The relay blocks the losing frame before delivery. The sender must persist its Outcome and the receiver must retain its previous rows. Before release both cells must show the winning Outcome bytes and transition, close time present, attempt 1, exact cancellation requester/details or StartToClose failure with CancelRequested retry state. After release and four-shard acknowledgment, each cell's ordered CHASM data, metadata and db_record_version must match its own pre-release value.

The cancellation winner is a snapshot. The Go timeout winner is a **mutation from v2/count 2**, not a full snapshot, despite the receiver having closed at v11. Rust previously rejected divergent deltas and lacked a TimedOut status mapping. It now releases both leases, requests SyncWorkflowState using the receiver's divergent tip, applies the repair through existing snapshot guards without recursive repair, and verifies transition coverage before acknowledging. The original delta is not overlaid onto a competing close. The LastAttempt failure supplies timeout details.

Fixture diagnostics: 52124595432 exposed a competing overdue timer on Go promotion and an unexpected count 4 in the combined fixture. The cases now use independent databases. Only the all-Go cancellation-winner job uses a disposable build overlay delaying the original active cell's matching pure timer before lock acquisition by up to 45 seconds. It does not change the standby timer, CHASM rows, clock or envelopes. In 52126622719 the long hold saw a Go verification redelivery and the Rust leg exposed the actual v12 delta shape. The 14-second timeout now closes before that stream reconnect in the passing pair. No application retries. These tests do not prove native Rust timer generation, restart recovery, different run IDs, or behavior across prolonged stream disconnects.
