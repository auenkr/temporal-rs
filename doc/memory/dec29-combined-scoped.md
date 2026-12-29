# Scoped integration candidate

The combined source at `7b36d6aec` descends from corrected parallel CI revision `0934954ff`. The prior full run 52561455882 covers the base. The following focused runs cover individual changes and leave the combined revision awaiting validation.

- [Scanner cleanup](worker-history-retention.md) passed against [Go History](https://github.com/auenkr/temporal-rs/actions/runs/52562240383) and [Rust History](https://github.com/auenkr/temporal-rs/actions/runs/52564040525/job/162638492281) with Go peers. The Rust run checked the sole listener and stable process IDs. Both preserved the same-ID successor and recent mutable state, matched the expected retry warning and verified cleanup in SQL.
- [Restore composition](worker-restore-composition.md) passed 52564107537 with explicit scoped construction. The stock provider stays disabled. Checkpoint recovery and bidirectional takeover passed 52558580160 and 52561592243.
- [Deployment takeover](worker-deployment-live.md) passed 52562735277 with Go Matching. Shared header checks passed 52560410199. Rust Matching deployment takeover remains separate.
- SDK retry comparison passed 52557626778. Former-active flush passed 52559639954. The flush gate precedes ordinary polling and stays separate from losing-input readmission.
- [Cross-namespace](history-nexus-cross-namespace.md), [external](history-nexus-external.md) and inbound Nexus fixtures are manual. Inbound run 52561912506 used Go Frontend. Rust Frontend callback parity remains outside this checkpoint.

The integration preserves the corrected CI gates. Dedicated manual scenarios require separate dispatch and are outside the default matrix.
