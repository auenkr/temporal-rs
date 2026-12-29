# Native callback backoff across sender History replacement

[Actions 52603006067](https://github.com/auenkr/temporal-rs/actions/runs/52603006067) passed at e2c1fdce7945306f94ff3caa59e4ea97a10a71aa from main 3ad6196f6 plus the [Rust sender fixture](history-nexus-rust-sender.md). The incremental code is 867337ca1. Skip the temporary push trigger and restoration. No runtime edits.

| Target Frontend | Job | Artifact | SHA-256 |
| --- | --- | --- | --- |
| Go | 162773488699 | 18180043762 | 589c4032790b2ae904422f44cd469c2ccb4288cc80cd6665bcc82c26f900b320 |
| Rust | 162773489061 | 18179502781 | 893702be7226dcb8f2f1954a0a5fea30b8f89018c807c7d20376ea3e18ef252a |

The [manual workflow](../../.github/workflows/history-nexus-sender-swap.yml) runs these pairings for each target Frontend. The independent sender has a separate loopback PostgreSQL instance and a stable Go Frontend, Matching and Worker. Only sender History changes during its scheduled backoff.

| Target History | Sender History |
| --- | --- |
| Go → Go | Go → Rust |
| Rust → Go | Rust → Go |
| Rust → Rust | Go → Rust |
| Go → Rust | Rust → Go |

## Verified sequence

1. While target History was stopped, the original sender received 503 without a retryability header. Target SQL was unchanged. Sender SQL and Describe agreed on BACKING_OFF, attempt 1, with a future deadline.
2. The fixture sent SIGTERM, required a clean exit and reaped the old sender before launching the successor. It verified the new PID, executable and listener on 127.0.0.2:7234. The decoded callback protobuf matched before shutdown, while stopped and after replacement. All eight successor Describe deadlines matched the originals to the nanosecond while target History was still absent.
3. Target History recovered before the deadline. The successor retried automatically and received 200. Sender SQL and Describe agreed on SUCCEEDED at attempt 2. The response ledger contained exactly one 503 and one 200 per operation. Each target persisted one transition, version 3 → 4 and transition count 2 → 3. Live and cold Go readback matched. Both jobs passed certificate cleanup.

The initial and maximum intervals are configured at 28 seconds to accommodate both replacements. The comparison uses the actual persisted deadline, including scheduler jitter. This covers four graceful replacements in each sender direction, with a successful workflow result. It does not cover abrupt sender death, a deadline expiring while stopped, all possible sender/target pairings, or a retry exactly at the scheduled instant.
