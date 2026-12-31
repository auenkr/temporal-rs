# Frontend recovery during upgrade and rollback

[Focused Actions run 52968855563](https://github.com/auenkr/temporal-rs/actions/runs/52968855563) passed on e68196e3a from cabaf5ec7. [Artifacts](https://github.com/auenkr/temporal-rs/actions/runs/52968855563/artifacts/18333206282) contain ledgers, recovery summaries, process logs and queue counters. Use the Frontend rolling network workflow with the interrupt input enabled to repeat.

Four alternating pairs used the [delayed network fixture](frontend-rolling-network.md), pinned Go and production release Rust, independent stores and eight starts per second. Each arm moved from Go to the candidate and back to restarted Go. At both switches the relay namespace dropped 100% of outgoing packets in both traffic directions for a requested 600 ms. The measured time from switching to completion of the restore command was 609–610 ms. The 5 ms one-way delay remained. Netem counted 419 dropped packets across 16 interruptions. Maximum launch lag was 1 ms.

All 3,840 workflows completed with the expected result, exactly one signal in history, a unique run and reconciled visibility. No lost or duplicate signals and zero terminal failures across 11,520 logical starts, signals and deliberate replays. Every interruption exercised retries on both first signals and replays.

## Recovery by pair

Each cell gives the last acknowledgement in milliseconds after restoration for calls issued during the interruption, then explicit retries among those calls. Includes workflow starts, first signals and scheduled same-ID replays. Both rollback endpoints are Go.

| Pair | Upgrade to Go | Upgrade to Rust | Rollback from Go | Rollback from Rust |
| --- | --- | --- | --- | --- |
| A | 139 / 6 | 123 / 6 | 144 / 6 | 196 / 7 |
| B | 143 / 4 | 117 / 6 | 130 / 6 | 121 / 6 |
| C | 127 / 6 | 112 / 7 | 118 / 6 | 125 / 6 |
| D | 121 / 6 | 118 / 5 | 116 / 6 | 128 / 6 |

Upgrade calls drained within 143 ms for Go and 123 ms for Rust. Rollback took up to 144 ms after Go and 196 ms after Rust. There were 51 explicit retries in Go control arms and 55 in Rust arms, including 5 and 6 respectively for calls issued outside the measured windows. Calls already in flight can encounter the same interruption.

The fixture retries a signal or replay once on first-attempt deadline expiry at 350 ms, preserving the workflow, run and request ID within the original five-second budget. The scheduled replay itself is excluded from retry counts. Starts have no fixture retry. SDK-internal attempts and TCP retransmissions are uncounted. The restore timestamp includes command overhead. These small cohorts on one VM with shared TCP relays exercise bounded client and worker path loss only. Backend connectivity remains intact. No production recovery bound follows from the observed maxima.
