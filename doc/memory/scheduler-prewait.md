# What moved the strict scheduler clock before target two

Reused Actions `52190177964` at `740e2148f` and compared the direction of the differences with `52187204433`. No new run. Both failed. See `scheduler-watcher-cursor.md` for the preceding run's stage breakdown and the measured timer shifts. This note explains why the later run reversed two pairs.

## Reconstruct the first completion

H is the last persisted heartbeat of watcher 19. W is sampled immediately after draining target one and before looking up target two. Use fields 1 and 3 of `temporal_*-watcher.txt`, the embedded times in `overdue callback`, first `blocker-attempt` and `blocker-return`, and the same connection's post-launch READY in `03-frontend-go.log`. The first five durations sum to W − H before rounding. The final column is the independent recorded 30s result. All times are seconds.

| Pair | History | H to due | Due to launch | Launch to read | Read | Return to W | W − H | Wait to target two |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| go-to-rust | Go → Go | 24.415 | 5.155 | 5.351 | 7.238 | 0.176 | 42.336 | 24.688 pass |
| go-to-rust | Go → Rust | 22.756 | 5.150 | 5.343 | 1.889 | 1.118 | 36.254 | **30.371 fail** |
| rust-to-go | Go → Go | 20.586 | 5.182 | 5.351 | 0.003 | 3.228 | 34.350 | **32.677 fail** |
| rust-to-go | Rust → Go | 24.249 | 5.152 | 5.347 | 7.533 | 0.175 | 42.456 | 24.570 pass |
| rust-to-rust | Go → Go | 22.155 | 5.110 | 5.329 | 0.003 | 0.126 | 32.723 | **34.288 fail** |
| rust-to-rust | Rust → Rust | 21.187 | 5.109 | 5.326 | 7.191 | 0.120 | 38.932 | 27.985 pass |

The persisted callback deadline is selected before replacement and independently of the watcher heartbeat. In go-to-rust even the outgoing service was Go in both lanes, yet the due ages differed by 1.660s. The fixture deliberately waits until due + 5s, inspects offline state and launches History. The callback's stored delivery time was only 113–199ms after launch across all lanes. Cluster readiness and callback verification occupied nearly identical launch-to-read intervals. The largest differences appeared in **when Frontend could use its existing channel and when the SDK next tried the read**.

| Pair and lane | Blocker run prefix | READY relative to first read | SDK Unavailable count | Idle gap after READY before final attempt |
|---|---|---:|---:|---:|
| go-to-rust control | f31af7d8 | +4.995 | 4 | 2.240 |
| Go → Rust | edfd9d5c | +1.876 | 2 | 0 |
| rust-to-go control | 65e192bb | −3.800 | 0 | 0 |
| Rust → Go | 706120a6 | +4.912 | 4 | 2.618 |
| rust-to-rust control | d503537f | −0.127 | 0 | 0 |
| Rust → Rust | 986abdbf | +5.263 | 4 | 1.926 |

The gap is part of the read, counted only between SDK attempts. For edfd9d5c the final attempt was in flight as the channel became ready. In the two immediately successful controls the channel was already available. The successful inner History RPCs took 0.86–1.63ms. The opposite outcomes with the same returning Go service show why read duration alone is a poor measure of History processing.

* Go → Rust opened 6.082s younger. Its 5.349s shorter read and 1.660s earlier due age outweighed 0.942s more work after the read. Recovery after the heartbeat deadline saved just 0.399s.
* Rust → Go opened 8.106s older. Its 3.664s later due age and 7.530s longer read outweighed 3.053s less work after the read. The two returning Go lanes reached target two within 2ms of each other in heartbeat age.
* Rust → Rust opened 6.210s older. The 7.188s longer read dominated the 0.968s earlier due age. In `52187204433` the same direction opened 2.780s younger and failed. All six lanes in each run drained in order.

## Shutdown ordering and runtime decision

`backoff before replacement now` to `overdue callback stopped` was 28–75ms for the four outgoing Go owners and 2.021–2.026s for the two outgoing Rust owners. This is a real difference. Pinned Go `service/history/service.go` stops the handler or shard controller before waiting for gRPC GracefulStop. The rust-to-go control logged handler shutdown at 00:05:44.277 UTC, 2ms after eviction began. Rust `startup/running.rs` drains service membership, waits for the server with the default 2s grace (`startup/mod.rs`, `startup/serve.rs`), then calls History stop, which stops the shard controller. The candidate logged signal at 00:11:27.160 and shard shutdown at 00:11:29.164 UTC on December 28, 2026. This is consistent with consuming the grace period. The timestamps do not identify which outstanding request kept the server open.

All six stops completed at least 19s before due. The extra shutdown time overlaps the wait to an absolute due time, so adding it to the table would double-count it. Changing when a connection closes could shift subsequent reconnect attempts, but the traces do not isolate that causal effect. Both outgoing Go lanes in the go-to-rust pair already show a large spread without the shutdown-order difference.

No compatible runtime fix for the strict misses is demonstrated. Making the read or shutdown faster can open W earlier. Delaying completion to spend the heartbeat interval, altering callback jitter, resetting the persisted heartbeat or bypassing the retry policy would change the behavior under test. A shutdown-order change would need separate evidence that in-flight requests drain safely during shard release. Keep the existing deadlines, checks and failures. The post-read interval includes durable checks, first-target lookup, completion and result retrieval. It cannot be attributed to one write from the boundary logs alone.

## Two slower first-target completions

In `scheduler_to_workflow_drain.go`, after logging `target=1 started` the fixture calls `completeTask` (poll then RespondWorkflowTaskCompleted in `reset.go`) and reads the result. The two outliers spent 3.075s and 0.958s here versus 11–18ms elsewhere. In both, Frontend's target-specific first and final history RPCs succeeded on READY channels in under 2ms each.

The rust-to-go **Go control** has separate Matching evidence. In `01-matching-go.log` run `01a2b9f7-a40b-7445-b9a4-1b4427c12a16` logged AddWorkflowTask Unavailable with History connection refused at 00:06:16.360 and 00:06:17.518 UTC, between the target-one log at 00:06:15.370 and drain at 00:06:18.446. Frontend had been READY since 00:06:11.414. This identifies disrupted task delivery while the Frontend history path was healthy. In Go → Rust, Matching also logged connection errors at 00:16:05.823 and .872 during the 0.958s interval, but those lines lack the run ID. Do not assign that entire interval to Matching. In both cases these delays pushed W later and reduced the remaining heartbeat wait.
