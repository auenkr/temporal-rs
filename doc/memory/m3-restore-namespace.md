# Namespace restore workflow

The M7 system workflow inventory in `go/service/worker/restorenamespace/fx.go`
registers the workflow and two activities separately. The Rust workflow can
run with Go activity owners. General default queue polling stays disabled.
The eval's `--restore-only` mode registers the workflow alone. Go uses
`LocalActivityWorkerOnly` to leave both activity tokens to the test driver.
No real namespace is refreshed or transitioned by these probes.

`RestoreVersion` is an int64. The fixture uses 9007199254740993 to expose
loss through floating point JSON conversions. The workflow emits the same
job on both activities. `RefreshExecutions` uses a 20-year start-to-close
limit, a one-minute heartbeat and 10s / 1.7 / 5min retry policy. Only a
successful refresh writes `RestoreStats`, before `CompleteRestore` with a
one-minute timeout and 1s / 2 / 1min retry policy. A superseded restore
returns a non-retryable `NamespaceRestoreStopped` from either activity.
An early stop must leave no memo or completion task. A late stop retains
the memo. The frontend reads the same key when the refresh is no longer
pending. The live probes hold the token across owner switches, inspect
workflow-task identities and activity inputs, then replay each closed
history with the pinned Go implementation and the Rust registry.
