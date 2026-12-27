# Direct History integration: ten plus three independent passes

Base `027c447cf1b874b16bf434b15c4fb7c5cf9609bc` is already in M2's
`c25f5ba0`. Apply only the following picks in order and the selector/notes
commit, or merge `t3/history-thirteen-verified`. Do not replace M2's runner.
Coordinator-confirmed Actions evidence (source -> integration):

- 52064469634: 76a392e8234aa5e7039bde8c5172f4921966aad2 -> 05b2604a7fa8aa3f280560831fb5559d248893ae
- 52064921525: 0fee4f2a1c002f91f67bde9693cc98e1cc5c8517 -> 0c26604cf546313506dedcd0eaa7703cf74f878f
- 52065354283: c4277bd0dcd6ef9ed466b91e69f38016fd1b18ce -> 65409848ebb6c8b245eafef6896a15b30402bdee

Before selector edits all three fixtures and the only Rust delta (child.rs
first-task retries, parent clock and backoff) matched c4277bd0. Keep that
Rust change with scheduling. No optional CHASM, direct reset, ReplicateEventsV2
or delayed rebuild changes. No combined thirteen-case run or selector rerun.

For later disposable Actions verification use `history-remove-signal.yml`
with `scenario=history_signal_with_start` or `scenario=history_schedule_task`;
`history_remove_signal` remains available. Artifact and manifest follow the
selected scenario, not the integration branch. Preserve these choices if
later merging the disabled replication workflow edits. Reapply is deliberately
separate: `history-direct-reapply.yml` sets `history_direct_reapply` for
`global-restore`, not `evals run`. Expect eight direct calls per lane and
warm deduplication but a second signal on cold redelivery to Go. Neither the
ten-case runner nor native stream and DLQ selections implicitly run this case.
