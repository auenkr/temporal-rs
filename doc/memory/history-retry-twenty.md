# Single-revision standalone retry comparison

The isolated caller runs 8 failure jobs (two owners × two replacement owners
× cancel/exhaust) and 4 each for timeout same-owner, timeout takeover and
insufficient budget (two initial owners × Heartbeat/StartToClose). The last
three groups use neutral failure axes. Each job has disposable PostgreSQL.

Base `cbb714a9` already combines `d008686d6` timeout support and the Rust-only
`072527c07` cancellation delta. Do not reapply those dependencies. The failure
fixture matches `8ecf3545c`, the budget fixture matches `7db68baa4`. Keep the
Go pin, Rust gates, marker checks and all persisted-state and late poll checks.
Separate timeout cancellation and pre-expiry budget takeover are not counted.
No combined result claimed until all twenty jobs pass at one SHA.
