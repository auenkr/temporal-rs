# Rust Matching during a pinned Go History restart

Actions `52198253405` at `16e4610198550204186a4c464cc2a26c06acacfa` **failed**. One job ran the paired `scheduler_to_workflow_drain` long outage once per implementation. The Go control missed the strict deadline and Rust Matching passed. The comparison retained the Go failure. No reruns. This adds runtime coverage to `scheduler-matching-peer.md` and leaves all prior misses intact.

## Isolation and reproduction

The reusable eval workflow's opt-in `scheduler_matching_pair` selects one default-source job with `scheduler_long_outage`, `scheduler_retry_blocker`, `scheduler_callback_fault`, `scheduler_backoff_handback`, and `scheduler_backoff_overdue` enabled, iterations 1. The disposable instrumentation records the actual Rust TCP peer, link state and workflow start call boundaries. No production source change. The temporary push caller is restored after testing. Use artifact `evals-scheduler-matching`.

`baseline.json` identifies Go Matching PID 33470 and `rust_matching.json` identifies the Rust release executable PID 38177. Both have Go Frontend, History and Worker, pinned to `6f1263af4`. Both have History logs 02, 05, 06, 07 and 08 in Go. Only Matching changed. Independent PostgreSQL databases use fresh UUIDs for the same held first target and deferred second target. Both logs report exactly one callback, two targets and two completions in order with the original blocker, retained result, scheduler state and watcher checks. The same 30s assertion starts immediately after the first drain. Later observation never converts a miss to a pass.

## Delivery and peer observations

Join `reverse drained ordinal` to the dashed run UUID in `01-matching-{go,rust}.log`, scheduled event 2. Rust `result=None` means no error. Rust SystemTime values are Unix seconds and nanoseconds. The Rust wrapper times a logical History call and Go's generated client times individual invocations, so failed attempt counts would not be directly comparable.

* Go channel `0xd7c81509008` entered TRANSIENT_FAILURE at 01:13:44.500 UTC. Membership re-added 127.0.0.1:7234 at 01:14:11.961. The same channel was READY at 01:14:12.350, 0.629s after launch. Both target runs `01a2ba35-e676` and `01a2ba36-ec55` successfully recorded once on that peer, taking 5.46ms and 4.57ms. The first record began 4.874s after READY.
* Rust link `0x7fb1c43051a0` logged Ready before replacement and again at 01:20:00.257665 UTC, 7.510s after launch. The first record began at 01:20:00.257370. TCP peer 127.0.0.1:7234 was observed 0.203ms into that call. `01a2ba3b-10f5` started successfully from backlog in 7.22ms. A late delivery at 01:20:30.054 returned NotFound with workflow execution already completed. `01a2ba3c-16df` started successfully by sync match in 4.77ms. No second successful start was observed. No failing link transition or unavailable target record was logged for Rust.

Rust `temporal-rpc/src/client/link.rs` returns a dropped tracked connection to Idle and can begin dialing on demand. The observed Rust dial coincided with the first start call. The 7.510s launch-to-Ready interval therefore cannot be read as time spent failing to connect. Go READY and Rust transport Ready have different semantics. Rust peer evidence is socket-level, while Go supplies the RPC peer. This is a same-address replacement. Neither routing to a different host nor Rust recovery from an observed failed target start was exercised.

## Why the strict results differ

Seconds from `temporal_{baseline,rust_matching}-watcher.txt` and embedded Actions timestamps, rounded independently. H is watcher 19's persisted heartbeat, W the strict anchor and T the second target's history start.

| Matching | H to callback due | Blocker read | W − H | Retry age | T − H | T − W | Strict |
|---|---:|---:|---:|---:|---:|---:|---|
| Go | 22.226 | 0.003 | 32.909 | 66.998 | 67.021 | 34.112 | fail |
| Rust | 24.698 | 1.996 | 37.388 | 66.999 | 67.030 | 29.642 | pass |

The candidate's callback due age was 2.472s later. Its pinned Go Frontend was still reconnecting during two Unavailable blocker reads before the third succeeded, adding 1.992s relative to the control. These pre-wait differences explain nearly all of the 4.479s later anchor. The Go window expired 2.091s before the heartbeat deadline. Both watchers restarted on attempt two after heartbeat timeout. Target two started only 9.3ms later in heartbeat age with Rust Matching. Neither target-one delivery failed in this sample. There is no basis here for a runtime change, a claim of faster Rust recovery or a relaxed gate.

M2 exposes this isolated pair via the manual `history-scheduler-matching-pair.yml` caller. The result above applies to the source revision only.
