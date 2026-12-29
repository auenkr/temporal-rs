# Cross-language restore recovery

[Actions 52561592243, job 162629943856](https://github.com/auenkr/temporal-rs/actions/runs/52561592243/job/162629943856) passed both directions at 9baea47af45fb666b89e743de7dc5b21adcff5b9. Artifact restore-live 18162666404 separates each path's activity protobuf, blocked and resumed tokens, acknowledgment files, test and server logs. One build used Go 6f1263af4e13f70502187053004d4680d582e043 and Rust with worker-batch. The runner recreated both PostgreSQL databases between paths.

| Source PID | Replacement PID | Restore ID | Test duration |
| --- | --- | --- | --- |
| Go 32306 | Rust 32344 | 65a47c77-ea2f-4901-97b0-430dd23928b3 | 77.29 s |
| Rust 33309 | Go 33347 | 949c80f5-526a-45a5-bd11-5be3c4b12ead | 77.73 s |

Each source refreshed one of three open executions and blocked before reading page two. The test required PostgreSQL schedule 5, attempt one, source identity, 1/3 progress, zero skipped and the exact 170-byte continuation before SIGKILL. The other implementation resumed with those bytes, without a recount. History recorded the same schedule on attempt two after heartbeat timeout, then completion on attempt one. Workflow task completions carried source, replacement, replacement identities with no failed workflow task. The acknowledgment ledger covered all three run IDs once, split one and two. Result and memo retained the source start time with 3 processed and 0 skipped. No activity rows remained. Admin returned the same restore ID completed at version 2 with close time.

## Scope and reproduction

Use the manual worker-restore-live.yml input path of both, go-rust or rust-go. The default rust-rust preserves the earlier case documented in worker-restore-live.md. The final workflow removes the branch trigger and makes the clean Go overlay formatting check mandatory. Integrate the cumulative delta over 38d059cd6.

Go Frontend, History and Matching stayed fixed. Disposable overlays isolate both Workers to evals-restore-control and wrap real visibility reads to limit pages to one entry. Go uses its registered restore component and SDK client with scoped identity. The original temporal-system job supplied the input and remained pending until explicit cleanup. No stock registration, production polling, or activation guard changed. This covers a durable page boundary on one cluster. It does not assess a pre-checkpoint crash, lost Admin acknowledgments, multi-cluster failover or automatic system-queue takeover.
