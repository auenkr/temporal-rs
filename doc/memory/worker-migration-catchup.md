# Worker migration catchup

Base `485874456`, Go `6f1263af4e13f70502187053004d4680d582e043`.
In `go/service/worker/migration/fx.go` the first workflow is registered as
`catchup`. Rust callers explicitly opt into `migration::register_catchup`
on a private registry. No service queue, cluster client or activity binding
is installed. This leaves the production registration inventory unchanged.

[Actions 52250238236](https://github.com/auenkr/temporal-rs/actions/runs/52250238236)
at `e52a03a8db6d80ba9794af3240e269e6cebdcb13`, job 161579584757,
passed Go and Rust replay of all six histories and focused Clippy with
warnings denied. The catchup-replays artifact contains both logs and the
six protobuf histories. Legacy, current and failed lifecycle emissions
completed successfully. Wait failure preserved the Fixture cause. Both
invalid inputs returned their respective required-field errors. The Go
step also ran the pinned TestCatchupWorkflow mock. The follow-up commit
uses the runner's gofmt output and rustfmt patch with these notes.

Check Namespace before CatchupCluster. TargetCluster is optional. Both
validation failures are non-retryable InvalidArgument errors. The Go change
ID `migration-workflow-lifecycle-events-20260819` controls whether to emit
two lifecycle activities. Old histories without a marker must go directly
to WaitCatchup. On the versioned path, a failed emission cannot replace the
wait outcome. The final emission uses a disconnected context. WaitCatchup
uses one hour start-to-close, ten seconds heartbeat and constant one-second
retries. Each lifecycle activity has ten seconds and one attempt.

The Actions fixture overlays a test into the pinned Go package only on the
runner. It constructs synthetic protobuf histories with scheduled activity
IDs equal to event IDs. The version marker explicitly records no search
attribute upsert. A Go workflow wrapper checks observed errors and completion.
The Rust replayer runs the exported registration and a second wrapper that
checks error type, non-retryability and required-field messages because a
failed terminal event alone is insufficient. No activity worker runs.

Limits include real replication lag detection, heartbeat persistence,
cancellation, search attribute upsert, actual lifecycle logging, raw payload
and retry option equality, and cross-process takeover. Replay exercises
command ordering and outcomes. It does not prove these operational paths.
