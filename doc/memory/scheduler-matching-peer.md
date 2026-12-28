# Matching delivery to the held scheduler target

## Retained cases

The first deferred workflow exists before the outage. The fixture polls its `sentinel-test` workflow task only after verifying the blocker. Match `reverse drained ordinal=1` to the dashed UUID in `01-matching-go.log` and use the target workflow ID as a second check. The rows below are outer AddWorkflowTask failures for that specific run. Repeated log lines for unlabelled History errors are excluded. Times are UTC within each job.

| Actions | History | Target run prefix | Frontend History READY | Matching AddWorkflowTask Unavailable | Target one drained |
|---|---|---|---|---|---|
| 52187204433 | Go → Rust | 01a2b9e1-46ef | 23:41:44.350 | 23:41:50.075, 50.193, 51.095, 51.146 | 23:41:51.222 |
| 52187204433 | Go → Go (rust-to-go control) | 01a2b9db-c08d | 23:35:52.991 | 23:35:54.542, 54.758 | 23:35:54.827 |
| 52190177964 | Go → Go (rust-to-go control) | 01a2b9f7-a40b | 00:06:11.414 | 00:06:16.360, 17.518 | 00:06:18.446 |

All eight failures reported connection refused at 127.0.0.1:7234. In all three cases Frontend had already used its own channel to read target one. Matching and Frontend are separate processes. Their channel state and reconnect schedules are independent. These logs cannot show whether Matching made a fresh TCP attempt at the time of each RPC. Unavailable can surface an earlier connection failure. The unlabelled errors for the Go → Rust lane of `52190177964` remain unassigned.

## Pinned behavior

Go `6f1263af4` `client/history/client.go` selects the basic redirector by default. `redirector.go` resolves the shard then obtains a pooled connection by address. Explicit ShardOwnershipLost with a new owner can redirect. A transport failure does not name another owner. `connections.go` reuses non-shutdown channels, even during transient failure. Removal schedules eviction after `history.connectionCloseDelay` (60s), checked every 30s. Re-addition cancels eviction and the reaper also checks current membership. The optional caching redirector resets connection backoff when installing a shard entry. `evals/config/matrix.yaml` enables neither that cache nor the zero-delay control from `scheduler_reconnect` in `chasm.md`.

Rust `temporal-client/src/history/redirector.rs` and `pool.rs` implement the same distinction between shard lookup and pooled transport. The defaults are also cache off, 60s close delay and 30s checks. `temporal-rpc/src/client/link.rs` maintains its own jittered dial backoff. This is a source comparison. The scheduler fixture keeps Matching and Frontend pinned to Go and changes only History. It cannot benchmark Rust Matching's dialer.

Go `service/matching/matching_engine.go` records a workflow start with History before returning the polled task. On ordinary Unavailable the poll loop finishes that delivery with the error and continues polling. A synchronous add can therefore fail while a poll is outstanding. Repeated adds do not by themselves imply multiple recorded workflow starts.

## Targeted comparison 52194821976

**Failed** at `ecfaf1220e25807e9263a22e903f561708c9f148`. One paired Actions comparison extended the long-outage overlay to Matching. It observes existing membership notifications, channel state changes, RecordWorkflowTaskStarted calls with gRPC peer output, and AddWorkflowTask entry and return. No extra connection, RPC, retry, wait or change to service code. The old traces only showed Frontend readiness.

Use the first target's run from `reverse drained ordinal=1`, event 2. Read `history-membership`, `blocker-channel`, `target-record` and `target-add` in `01-matching-go.log`. Join channel pointers within one process only. Compare `03-frontend-go.log` independently. READY times are seconds after replacement launch. Failure counts are inner record calls with TRANSIENT_FAILURE, then synchronous add returns with connection errors. These are different layers and need not be one-to-one. Exclude `remote sync match failed` forwarding misses. Strict waits come from watcher fields five minus three, verdict from field six.

| Pair | History | Run prefix | Frontend READY | Matching READY | Failed records | Failed sync adds | Strict wait (s) |
|---|---|---|---:|---:|---:|---:|---:|
| go-to-rust | Go → Go | 01a2ba18-4db8 | 6.552 | 7.855 | 19 | 0 | 29.048 pass |
| go-to-rust | Go → Rust | 01a2ba1c-e8e5 | 1.345 | 8.653 | 28 | 14 | **32.320 fail** |
| rust-to-go | Go → Go | 01a2ba17-7847 | 5.871 | 7.787 | 6 | 3 | 29.309 pass |
| rust-to-go | Rust → Go | 3b5f19f1 | 1.854 | 0.644 | 0 | 0 | **36.135 fail** |
| rust-to-rust | Go → Go | 01a2ba18-5152 | 6.308 | 0.196 | 0 | 0 | **31.458 fail** |
| rust-to-rust | Rust → Rust | 673830a7 | 6.379 | 5.709 | 0 | 0 | **31.957 fail** |

All six Matching channels saw removal and re-addition of 127.0.0.1:7234 within the one-minute delay. The same process-local channel pointer went from transient failure at the outage to READY for the successful record. All 53 failed record attempts had that target, no peer, transient failure and a connection-refused error. Each of the six targets had exactly one successful record on READY with peer 127.0.0.1:7234. Four later calls for already drained targets reached a READY peer and received `workflow execution already completed` (both rust-to-rust lanes, Go → Rust and the rust-to-go control). These are closed-workflow rejections, distinct from transport failures.

For Go → Rust, Matching saw removal at 00:46:26.685 UTC and re-addition at 00:46:52.438. Frontend was READY by 00:46:53.235. Matching's first failed record at 00:46:57.353 returned in about 33 microseconds without a peer. Channel `0x1b5ddbdc8c08` reached READY at 00:47:00.543. The successful call began at 00:47:01.115 and ended at 00:47:01.128. Target one drained at 00:47:01.135. The Go control in the same pair also failed before READY, beginning at 00:42:02.176 and succeeding at 00:42:02.638 after READY at 00:42:02.600. A zero count of failed sync adds does not rule out failed record calls.

The retained channel was temporarily unusable after membership returned. No call selected a different, departed address. Reuse of the same host and port cannot test routing to a new address or distinguish process identity from peer address alone. The trace does not measure individual TCP dial attempts. The first-target delays precede the strict wait and can move it later. Both passing controls had failed records, while three lanes with no such failures missed. All six eventually drained in order. Keep the four strict failures and earlier failed results. No evidence supports changing eviction, forcing backoff resets, adding write retries or adjusting the 30s anchor.
