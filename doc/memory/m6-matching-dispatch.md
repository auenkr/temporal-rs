# Matching rejoin dispatch and retry identity

Use `evals.yml` with `scenario=matching_hosts`, `iterations=1`, `matching_trace=true`. The base is 16d877fc3. Only the Actions trace build instruments the pinned Go generated client, Go server handler and Rust handler. The client propagates one metadata ID per invocation. `routes.tsv` correlates that ID with time, opaque workflow and run keys, scheduled event, queue, intended connection target, actual transport peer, converted status, error type and grpc.OnFinish status. `receipts.tsv` records handler entry with process and implementation. `attempts.tsv` prepends invocation ordinal per workflow/run/schedule and receipt count. The event log records the workflow-task attempt separately. Restricted trace uploads exclude service logs and scenario payloads.

A retry can change partition. The pinned Go client's doAddWorkflowTask chooses a write partition on each load-balanced attempt. A client's converted error need not preserve the gRPC status when inspected with status.Code. A missing transport peer cannot identify the intended server. Record the connection target as well.

* 51943420679 at 1b2a65cad passed all four pairings. All 30 Unknown errors (five all-Go) were connection errors dialing 7335. No handler receipt matched any failed attempt. Each of 576 schedules had one successful call and receipt. The initial diagnostic artifact 17911051644 includes synthetic IDs and error strings. Subsequent traces use opaque keys and types.
* 51944169415 at b9d358d93, artifact 17910634511, failed the strict split assertion on Go primary and Rust peer in cycle two. Partition counts were [17,0,17,14]. All 18 calls to child 1 targeted 7335 with wire Unavailable converted to serviceerror.Unavailable and labeled Unknown. All 48 workflows reached the other three partitions. Waiting for estimates could never move those tasks. Go/Go also had wire Unavailable. A refreshed membership view does not prove the cached History connection has recovered.
* 51944908158 at 42dbd411c, artifact 17911492662, passed. In Go/Go, Rust/Rust, Go/Rust and Rust/Go order there were 10, 40, 24 and 0 retries. Every one of these 74 showed wire Unavailable, converted Unknown and no receipt. Each pairing had 146 successful dispatches for 146 schedules in 145 workflows. There were no repeated successful adds for the same schedule.

The separate lost-poll control leaves attempt 1 unanswered. In all four pairings scheduled event 2 started at 3 and timed out at 4. Event 5 scheduled attempt 2, which started at 6 and completed at 7. Two successful calls here represent new work. The original 51941163542 lacked scheduled IDs and wire statuses. Its 44 Unknown entries and two OK calls for one workflow cannot be classified retrospectively with certainty. The controls establish mechanisms consistent with both observations. No Rust handler difference is established by failed connections before receipt.

The readiness probe runs after all transition workflows complete. It selects a fresh queue with all four partitions on the rejoined peer and requires a real workflow to complete there before measuring the next split backlog. This preserves the original 48-task guard and keeps the first 12 rejoin submissions ahead of the readiness barrier.

## Final comparison

35c4dd2a0 run 51946039736 job 160607133070 artifact 17912560384 passed all four pairs. Each pair completed 144 transition workflows, two peer-only checks and one timeout control. All 588 workflows completed once. The 592 successful dispatches each had one receipt. No repeated successful schedule appeared. All 34 failed calls had wire Unavailable and no receipt. Count the peer-only calls separately in routes.tsv, since attempts.tsv filters to the main and timeout queues.

Times in seconds for cycles one and two. Loss starts at crash and ends with the survivor's local checks. Rejoin starts at launch and ends at restored owner and local load checks. Peer confirmation is elapsed from launch through transition delivery and the peer-only workflow, an upper bound on connection recovery.

| Primary / peer | Loss | Rejoin | Peer confirmation | Other retries | Peer-only retries |
|---|---|---|---|---:|---:|
| Go / Go | 5.29, 5.13 | 4.32, 4.56 | 4.73, 4.96 | 0 | 0 |
| Rust / Rust | 5.29, 5.45 | 4.58, 3.39 | 4.96, 3.78 | 0 | 0 |
| Go / Rust | 5.09, 5.14 | 2.51, 3.67 | 5.15, 4.06 | 13 | 10 |
| Rust / Go | 5.50, 5.24 | 3.30, 4.51 | 6.02, 4.97 | 1 | 10 |

Retries occurred with either peer implementation, including all-Go in the preceding control. Two cycles per pair are insufficient to establish a latency regression. No production changes were justified. Keep the SIGTERM eviction scenario separate when combining the shared harness with M10.
