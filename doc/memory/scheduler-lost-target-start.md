# Lost workflow task start reply after History replacement

Use the long outage inputs from `scheduler-rust-matching.md` with `scheduler_matching_pair` and `scheduler_target_start_fault` off and `scheduler_lost_start` on. One PostgreSQL job uses the Go source and replaces it with Go or Rust History. Matching, Frontend and Worker remain pinned Go (`6f1263af4`). See artifact `evals-go-to-rust`, in particular `01-matching-go.log`, owner 08 and the watcher files.

The eval arms Go Matching with the held run UUID while History is offline. For scheduled event 2 it discards the first successful decoded response and returns a retryable error. The client receives no usable response fields. No manual retry, delay or deadline change. The checker requires two successful wire replies with the same nonempty request ID, scheduled/start/next IDs 2/3/4, attempt one and identical start timestamp. After drain, the exact five-event history must link the task to completion and close, with the lost reply's request ID, start ID and timestamp on the durable start. This checks one logical start. It does not count physical database writes or test a second owner change between calls.

## Fixture diagnosis

Run `52219399243` at `d556adfd2` failed both history checks. A raw gRPC Unavailable injected outside ClientConn.Invoke bypassed normal error conversion. Neither lane retried the same ID. Both recorded event 3, timed out that task at event 4 after 10 seconds, then scheduled and completed a new task for eight total events. Both strict waits passed after the extra delay. Those passes do not establish replay.

Pinned Go `common/resource/fx.go` wires HistoryClientProvider to `common.IsServiceClientTransientError`. In `common/util.go` that calls IsServiceHandlerRetryableError, which matches the concrete *serviceerror.Unavailable. The corrected overlay returns that type at the post-interceptor boundary. This leaves the real client retry policy and both History handlers untouched.

## Corrected paired result

Actions `52222917895` at `20ce35a2cf61cc96add8672f1da4dc0185ab1047` **failed both strict 30s lookups**. The separate replay step passed. Both post-drain history checks passed with five events, one start and one completion. Both observed one callback and two completed targets. The temporary push caller was restored after testing.

| Replacement | Request prefix | Original and replay start (Unix ns) | Reply spacing | Wait age | Watcher retry age | Target two age | Target two from wait |
|---|---|---:|---:|---:|---:|---:|---:|
| Go | eb1de46c | 1798432363204960555 | 50.599 ms | 35.823 s | 66.999 s | 67.018 s | 31.195 s |
| Rust | 25b85ad4 | 1798432664858843709 | 47.780 ms | 35.999 s | 66.908 s | 66.931 s | 30.931 s |

Reply spacing is measured at Go Matching after each successful Invoke. Ages use the original persisted watcher heartbeat. Both strict windows ended before the watcher retry. The later diagnostic observations leave those failures intact. This single pair found no History replay divergence. No production change was warranted.
