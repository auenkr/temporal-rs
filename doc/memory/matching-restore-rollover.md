# Matching ownership rollover with pending V1 work

[Actions 52735421758](https://github.com/auenkr/temporal-rs/actions/runs/52735421758) passed on `79c61c371e02d7f743e1f904182b2873f2378df3`. Artifact `restore-live` 18236736509 contains each arm's lifecycle log, launch patch and shared product manifest. Job 32m30s, test step 26m34s. All 20 SHA-256 comparisons passed.

Manual `worker-restore-live.yml` inputs `path=matching-replace-paired`, `rollover=true` add a second SIGKILL. The default remains off. The earlier paired test checked only partitions represented by seven acknowledged rows. It did not establish ownership recovery for pending tasks on every partition. This fixture closes that coverage gap without a runtime change.

The first takeover retained seven acknowledged rows per arm before kill, offline and on successor startup. Under the original successor config, 64 fresh workflow tasks then landed on the root and all three non-root partitions of unpolled. Before polling, the fixture checked the actual V1 keys and payloads against the insert audit, namespace, run and workflow identities, scheduled event 2, and the 100000-ID lease block. All 64 remained present above persisted ack offline after killing the successor. A new process of that same implementation took over. The table lists persisted ack in root, 1, 2, 3 order, unchanged across the second kill.

| First swap | Second swap PID | Range 2 ack | Duration |
| --- | --- | --- | --- |
| Go → Go | 23650 → 23933 | 3, 1, 2, 1 | 403.39s |
| Go → Rust | 28575 → 28834 | 1, 4, 1, 1 | 395.69s |
| Rust → Go | 33333 → 33625 | 1, 4, 1, 1 | 393.38s |
| Rust → Rust | 38125 → 38403 | 1, 2, 2, 2 | 393.80s |

All 16 partition observations ended at range 3, ack 200000. Both implementations advanced over the unused tail of the prior block on drain. This is the last ID before range 3, not a count of deliveries. All 256 distinct fresh tasks completed, with no extra delivery on the bounded follow-up polls. All original acknowledged rows were gone at 75 seconds. The final SQL gate requires ack coverage for pending work, not deletion of every fresh physical row.

No runtime divergence was observed. This covers sequential owners, not overlapping live writers, V2 fairness or block exhaustion. Only the first replacement crosses implementations. The second restarts the successor after committed inserts and before polling. The 15-minute deletion interval applies only to the initial predecessor's isolated target queue.
