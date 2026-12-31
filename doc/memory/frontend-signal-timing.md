# Frontend signal latency by build profile

Use production release Rust for latency comparisons with optimized Go. The development build reproduced the [rolling load gap](frontend-rolling-load.md) in all three trials. Changing the build profile removed the multi-millisecond gap. No production change was justified.

[Focused Actions run 52959719240](https://github.com/auenkr/temporal-rs/actions/runs/52959719240) passed on c1f81f803 from 2ab236a19. [Ledgers, logs and timing summaries](https://github.com/auenkr/temporal-rs/actions/runs/52959719240/artifacts/18330195325) cover nine fresh store and namespace combinations on one runner. The workflow rotates Go/dev/release, dev/release/Go and release/Go/dev, with eight starts per second and an overlapping Go restart in each arm. The Rust arm named rust uses development settings with debug symbols disabled. The release arm uses the production release action.

Nearest-rank p95 in milliseconds for 224 matched first signals per arm (slots 72–295) and 208 matched replays (72–279, ending earlier to allow the replay delay). Each triple is Go / Rust dev / Rust release.

| Trial | First signal | First signal outside History handler | Same-ID replay |
| --- | --- | --- | --- |
| A | 7.478 / 12.766 / 7.151 | 1.827 / 6.357 / 1.967 | 1.942 / 6.557 / 1.873 |
| B | 6.643 / 11.680 / 6.838 | 1.809 / 5.576 / 1.946 | 1.645 / 6.751 / 1.628 |
| C | 7.139 / 11.536 / 7.287 | 1.898 / 5.968 / 1.951 | 1.759 / 6.714 / 1.671 |

The SDK records peer addresses and elapsed time. A build-only Go overlay timestamps entry and exit of the pinned History signal handler in every arm. All 8,640 calls reached the expected Frontend (7233 or 9233) and History (7234), with exactly two handler entries per request ID. Each matched window observed one SDK source socket and one Frontend-to-History source socket. No evidence of repeated dialing or misrouting appeared. All 4,320 workflows completed with a single signal, zero duplicates and at most 1 ms launch lag.

Subtract handler time per request before computing percentiles. First-signal median time before handler entry was 655–665 µs for Go, 2462–2511 µs for dev and 716–720 µs for release. After exit the medians were 534–546, 1631–1713 and 541–556 µs respectively. The residual includes SDK work, scheduling, serialization, transport, interceptors and probe logging. It cannot identify individual CPU costs. Release outside-handler p95 remained 53–140 µs above Go. Three trials on one loopback host do not establish production tail equivalence.
