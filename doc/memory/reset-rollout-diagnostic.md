# Reset rollout diagnostic

The isolated PostgreSQL eval in `evals/cmd/evals/workflow_reset_config.go`
calls `diagnoseReset` after History replacement and before either retry.
Use the [mixed History fixture](frontend-start.md#reset-deduplication-during-mixed-history-rollout)
with the initial disabled config. The replacement sequence is now default,
default, disabled, disabled. The fixture runs both ownership directions.

`workflow_reset_diagnostic.go` uses the disposable Actions database guard
and one read-only transaction. It joins the expected successor to the
current pointer and checks the serialized state. A missing current row,
unreadable state or disagreeing creation IDs fails the check. The diagnostic
never submits a reset. The surrounding fixture deliberately issues two
same-ID retries after the observation to check actual behavior.

- `missing_evidence=true` means the current creation ID does not match the
  reset request or its event 1 entry is missing. Reconcile the current run
  and reset lineage before retrying. This conservative warning cannot prove
  a duplicate will occur. The server compares the creation ID.
- `writes_disabled=true` means the fixture configured the replacement to
  skip recording reset IDs on new successors. The diagnostic takes this
  input from the fixture. It does not discover live configuration or infer
  the previous host's setting from persisted data.

A clean observation applies only to that successor at the time of the read.
The diagnostic neither locks the workflow against later changes nor repairs
older successors. Keep the default enabled across hosts.

## Verified combinations

[Focused Actions run 53048107777](https://github.com/auenkr/temporal-rs/actions/runs/53048107777)
passed on `ad7ebae79` with driver `0fc23c5eb`. Eight History swaps covered
32 workflows and 64 retries. Each job asserted four occurrences of every
warning pair across both Frontends and explicit and implicit targets.
Default means enabled through the empty server configuration.

| Initial | Replacement | Missing evidence | Writes disabled | Extra successors after two retries |
| --- | --- | --- | --- | ---: |
| Default | Default | No | No | 0 |
| Default | Disabled | No | Yes | 0 |
| Disabled | Default | Yes | No | 1 |
| Disabled | Disabled | Yes | Yes | 2 |
