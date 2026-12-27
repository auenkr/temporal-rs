# Scheduler and delayed completion integration

`7e8625baada8cd76a9cd46358039ec57b31b5c94` merges scheduler `bf97edaa`
with single-marker completion `f3c65f79`. Keep this revision separate from
the three-marker experiment. See [the completion contract](m6-delayed-completion.md)
for ownership, replay and branch comparison limits.

For each namespace-smoke dispatch set `global_restore=true` and the flags
below to true. Use separate refs pointing at the same commit to avoid
same-ref cancellation. All 44 jobs passed on attempt one.

| Additional flags | Actions run | Passed |
| --- | --- | --- |
| `delayed_completion` | 51888675921 | 8/8 |
| `stream_commit` | 51888678557 | 8/8 |
| `former_prefix` | 51888681472 | 8/8 |
| `divergent_reset` | 51888684457 | 8/8 |
| `reset_atomic` (PostgreSQL) | 51888687589 | 6/6 |
| `reset_atomic` and `reset_mysql` | 51888690568 | 6/6 |

The separate `application_worker` run 51888672837 passed the official Rust
SDK client and worker grid across all 16 service combinations. Default CI
skips that optional grid.

CI 51888669973 passed on attempt one. Job 160426182711 recorded 352
scenario passes and eight Rust Worker replacements.
