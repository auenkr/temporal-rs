# Matching row retention during idle and subsequent traffic

Manual worker-restore-live.yml path `lag-ack` extends 5e5ec22de. [Actions 52653824968](https://github.com/auenkr/temporal-rs/actions/runs/52653824968/job/162945296620) passed at 4ff88960d with pinned Go 6f1263af4e13f70502187053004d4680d582e043. [Artifact 18201856983](https://github.com/auenkr/temporal-rs/actions/runs/52653824968/artifacts/18201856983) contains go-go, go and rust lifecycle logs. Each uses Go Matching on disposable PostgreSQL. Only restore Worker order differs. No forced deletion, unload, runtime edits or cleanup tuning.

The seven active V1 Matching inserts for the original three runs were joined to task_queues by range hash and physical task queue ID. The fixture decoded TaskQueueInfo and checked the top-level ack against subqueue zero where present. A retained row matches the original key and payload. A covered task ID is at or below that partition's persisted ack. Above-ack alone does not prove deliverability.

After three unique completions, no further polls ran for 120 seconds. Samples at 0, 15, 30, 60, 90 and 120 seconds showed unchanged physical counts. The ack coverage stabilized by 30 seconds. Enqueuing 32 fresh workflows reached every partition with retained rows and left those counts unchanged. The next sample followed consumption of all 32 new workflow tasks. Only the original seven rows per arm are counted below.

| Worker order | Idle retained | Idle at/below ack | Idle above ack | After enqueue | After consumption | 75 s later |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Go to Go | 5 | 1 | 4 | 5 | 0 | 0 |
| Go to Rust | 4 | 3 | 1 | 4 | 0 | 0 |
| Rust to Go | 5 | 2 | 3 | 5 | 2 | 2 |

All seven original IDs per arm were covered by persisted ack within 30 seconds after consumption. The two remaining Rust-to-Go rows were root partition task IDs 5 and 6, range 1, ack 14 and approximate backlog zero at 75 seconds. Eight fresh inserts reached that partition. All 96 fresh tasks belonged to distinct expected runs, the final 12-second poll in each arm returned no extra work, and both stores retained the original completed current executions with next event ID 6.

Pinned Go service/matching/pri_task_reader.go completeTask advances the contiguous ack and calls maybeGCLocked. An in-flight deletion or zero gap suppresses another deletion. Otherwise the default batch threshold is 100 or the elapsed minimum is 15 seconds. doGCAt deletes through the captured in-memory ack. The interval is checked on completion, not an independent periodic purge. Separately pri_backlog_manager.go periodicSync calls db.SyncState at a jittered one-minute interval for ordinary queues. db.go persists changed metadata. This explains how deletion can precede durable ack updates and how covered rows can remain after a short burst. The observations do not identify an exact internal deletion invocation or prove a language-specific difference.

The idle window deliberately omits the prior drain mode's intermittent polls. The test covers this V1 subqueue-zero workload only. Later reclamation, V2 fair queues, and behavior after ownership changes remain unmeasured.
