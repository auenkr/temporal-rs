# Release Frontend rollout over a delayed network

[Actions 52964858443](https://github.com/auenkr/temporal-rs/actions/runs/52964858443) passed on 1fc8c9bc4 from d85ba35c4. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/52964858443/artifacts/18331715310) includes per-arm ledgers, process logs, network counters and timing.txt summaries for starts, first signals and replays.

Four independent pairs alternated Go first and Rust first. Each used fresh PostgreSQL databases and namespace, unmodified pinned Go services and either Go or production release Rust as the second Frontend. Eight starts per second for 60 seconds, first signal after four seconds, same-ID replay 1.5 seconds later. The SDK and workers switched from Go to the candidate near 12 seconds, then to a restarted Go near 42 seconds. Maximum launch lag was 1 ms. Every arm recorded 32 workflows and 12 replays crossing each switch.

All 3,840 workflows completed. Zero terminal errors across 11,520 logical start, signal and replay calls, zero duplicate signals, and all history and visibility checks passed. SDK-internal attempts were not counted.

## First signal p95 / p99 in ms

Nearest rank for the same 224 candidate slots (72–295) and 136 post-rollback slots (344–479) per arm. Rollback columns identify the preceding candidate. Both rollback endpoints run Go.

| Pair | Go | Rust | After Go | After Rust |
| --- | --- | --- | --- | --- |
| A | 15.375 / 222.412 | 15.379 / 84.422 | 26.196 / 35.040 | 13.857 / 14.947 |
| B | 16.944 / 311.004 | 15.078 / 170.542 | 15.171 / 25.782 | 14.937 / 17.170 |
| C | 15.278 / 73.757 | 36.791 / 236.714 | 15.635 / 22.078 | 14.743 / 21.688 |
| D | 15.359 / 42.969 | 21.094 / 119.651 | 15.548 / 20.494 | 15.630 / 24.434 |

Median trial p95 was 15.367 ms Go and 18.237 ms Rust. Median trial p99 was 148.085 ms Go and 145.097 ms Rust. Rust p95 rose in C and D, especially C. Each implementation had the higher p99 in two pairs. The third slowest observation determines candidate p99. These four trials cannot establish tail equivalence or attribute spikes to a specific service.

## Environment and limits

The Actions runner supported a dedicated Linux network namespace and veth pair. SDK traffic went from 192.0.2.1 to 192.0.2.2 on 7233 or 9233, then through a relay back to a host forwarder bound only to the veth address. Each direction exited the namespace once through a 5 ms netem queue. The queue reported 251,127 packets and zero drops. All signal and replay peers matched the scheduled route and all durations exceeded the 9 ms guard. If netem is unavailable, the workflow records sleep mode, which delays relay reads and must be analyzed separately.

This is a single hosted VM with TCP relays, fixed nominal 10 ms added round trip and shared CPU. Internal service traffic, control probes and storage remain local. There is no physical cross-host link, injected loss, TLS or production traffic. The candidate window includes the original Go restart. Timing includes relay scheduling and any SDK retries. Compare paired arms within this environment separately from the [loopback profile experiment](frontend-signal-timing.md).
