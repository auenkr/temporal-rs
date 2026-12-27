# M2 History retry-stamp pick

From `68ee3ba3`, cherry-pick only `48063ca87bc1259c297d733f5dc172c8a25a2770`
for production. Its three added lines in `temporal-server/src/services/history.rs`
match the production delta of `2f4296fd`. No probe, workflow, force-completion,
cache or other policy changes are dependencies. Do not also apply `2f4296fd`.
If M2 has other History settings edits, retain them and bind the global key
once, clone its handle into the shard factory, then read it for state settings.

Coordinator evidence: `52064991824` failed only the enabled Rust leg (paused
stamp 1 instead of 2); four-pair rerun `52067240680` passed at
`2f4296fd06fca86c7d5cbf29b8d4e8bbb45e8d13` per coordinator. This validates
the source change on that branch, not the isolated pick or M2 SHA.
Apply after the chosen M2 baseline and before the
next shared validation, retaining default and enabled controls. No extra run
requested. Workflow pause `52065307340` passed independently at `23d75b81`;
that does not cover activity retry stamp behavior.

## Source-only follow-ups, not included

- Go `configs/config.go` binds namespace-filtered activity failure limits.
  Rust declares the keys, but History settings inherit defaults for per-failure
  warning/error (2048/4096 bytes) and total error (4 MiB). `activities.rs`
  uses them for retry failure retention. The total warning threshold (2 MiB)
  has no corresponding settings field; Go uses it for logging only. Probe
  non-default limits separately, including a zero total error limit.
- Go checks `EnableCancelActivityWorkerCommand` at generation. Rust checks the
  namespace setting at dispatch in `history/worker_commands.rs`, but `close.rs`
  gates task creation on a setting left true. Compare persisted worker tasks
  with the flag disabled, not just delivery. No disabled-mode failure observed
  in Actions is claimed here.
- Default activity retry policy is already namespace-bound in `engine/commands.rs`.
  The stamp pick does not prove live config refresh on cached executions.
