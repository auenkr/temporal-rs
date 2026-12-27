# ReplicateWorkflowState evidence retention

The frozen `wip/m6-seven` candidate `04467fbd5665f69ae740c43f29a7543a1bc8bb6a`
remains unchanged. Its `52182908102` result is log-only. Do not backfill
that run or its strict inventory with this newer artifact.

`t3/history-replicate-state-artifact` changes only the state workflow at
tested revision `2a59533a6df1fd645afbf15a04bfa4cefa8a437b`. Targeted run
`52185716955`, paired job `161373410104`, passed with pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Actions uploaded seven files
as `history-direct-state` artifact `18007026388`, archive SHA-256
`124f18bf77be9f0b76176435c2061fa1faf716ea6aeb9a5ea65e8fdf77739e49`.

- `go.json` and `rust.json` are the two original scenario manifests.
- `state-go.trace` and `state-rust.trace` retain direct calls, persisted
  readbacks and before/after process proofs. Pipe failures propagate.
- `state/history_replicate_state/history-baseline/{go,rust}/target.json`
  identifies each four-service process set. The existing live proof checks
  arguments, executable and 7234 socket ownership on both sides of the
  scenario. The workflow cross-checks the manifest, revision and pin.
- `state-evidence.json` binds the ordered method calls to revision, Go pin,
  run and attempt. Each side must match the full 14-call status sequence,
  including four successes, and the measured direct History peer.

Go History PID/inode `14430/32942` and Rust `23177/48717` were stable
within their windows. Both snapshot reads per side retained next event 10
and `replicated-closed-queue`; transition counts stayed at 7 for Go and 6
for Rust. Preserve the raw per-lane stale errors rather than claiming
identical counter text. This is supplemental evidence, not a strict join.
