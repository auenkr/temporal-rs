# Shared History fixture initialization

Actions 52062084880 and 52062899637 failed at Go compilation, not at a
History RPC. Go follows dependencies through a scenario's Run function and
its helpers. Referencing the registered scenario's Name there closes an
initialization cycle. Use a selector constant shared by registration and
dispatch. The two offending paths were stickyTakeover (ffcc2003) and
historyVerifyChild (cb615ca3). No other EVALS_SCENARIO comparison in the
scenario package referenced a scenario variable on this head.

Backports skip individual CI. The History deletion workflow on
`t3/history-fixture-retest` compiles the complete eval binary first, builds
the pinned Go peers and Rust server once, then runs both implementations
with separate fresh PostgreSQL database pairs per scenario. The combined
job includes all seven affected scenarios plus sticky reset and mutable
poll controls. Failures are accumulated, never treated as passes. Inspect
`history-fixture-retest` per-scenario traces, comparison and manifests.
Results pending; combined validation covers the cumulative head, not each
historical branch independently.
