# Worker construction and callback recovery

Base `8043e9e14` passed the [combined Worker guard and startup comparison](dec30-worker-construction.md). The changes below have individual evidence. The combined revision still needs validation.

- [Retention](worker-retention-server.md) through `668a871bc` uses a deliberately injected Admin client. The second namespace and successor executions remained intact. The fixture starts scans immediately.
- [Restore](worker-restore-startup-overlap.md) through `0527ed9c6` preserves mixed transfer, eager and late startup modes. It compares two simultaneous checkpoints and checks exclusion throughout the drain.
- [Sender replacement](history-nexus-sender-swap.md) and [lost acknowledgment](https://github.com/auenkr/temporal-rs/actions/runs/52605936932) through `6d935c30c` distinguish sender state from target state. After the target committed and the original sender died before receiving the HTTP 200, the replacement received HTTP 400 on the duplicate. The sender recorded FAILED without another retry. The target stayed SUCCEEDED with one committed transition. Both implementations exhibited this outcome.
- [Pending update delivery](history-reapply-update-delivery.md) through `a1c56000e` matched with transition history enabled. With transition history disabled, pinned Go reported an empty transition history and Rust delivered the callbacks. This divergence remains open. The comparison preserves the guards on active clocks, offsets and fast-forward state. The existing crate-level visibility of the skipped-duration accessor remains necessary for activity metrics.

None of these changes enables stock restore or retention polling. The focused comparisons do not establish delivery under all configurations.
