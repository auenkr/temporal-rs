# Direct History cancellation request

At `68ee3ba3` the historyref generator supplies cancel events, not a live History RPC retry and handoff check. Pinned Go `6f1263af4e13f70502187053004d4680d582e043` in `service/history/api/requestcancelworkflow/api.go` selects current execution when first-run ID is present, skips guards for completed runs, and checks chain then parent before duplicate suppression for running runs. `consts.ErrWorkflowExecutionNotFound` starts with lowercase `workflow`; Rust's cancellation guard used uppercase. Only that error text changed.

The branch push job compares independent disposable PostgreSQL fixtures with Go peers, all-Go versus Rust History, then replaces History with Go on each side. It requires 13 ordered direct RPC results per side, exact status protos or empty success, and checks database request ID/flag, next event ID, scheduled task, external execution/initiation, event link, cause and identity. A deliberately unrelated explicit run ID tests current-run selection. Exact and changed retries must preserve history across takeover. A completed run must ignore both bad guards without changing history.

Actions evidence pending: inspect `history-request-cancel-direct` for both JSON manifests, probe logs and comparison. This does not test real parent routing, continued runs, in-flight buffering, worker acknowledgement, replication or failover.
