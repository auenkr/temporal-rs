# Deployment version startup in a private registry

The inventory at 0e24c1c17 counts production Components registrations.
Both workflow implementations already exist. Pinned Go workerdeployment/fx.go
registers VersionWorkflow first. Rust previously rejected a fresh legacy
version before it could schedule StartWorkerDeploymentWorkflow. Use
version_replay_registry for this isolated path. Existing polling keeps its
guard because it has no parent-start handler. No live activity is provided.

Verified branch wip/m6-deployment-version from 8da7c5a95 through
23792ef0d7f1aacab7cf66f72d7d6f9ae0a4a135. Actions 52266353994 job
161632255707 artifact 18037278161 passed five pinned Go and Rust cold
replays, 12 task comparisons, 66 ordered commands, 41 runtime tests,
formatting and focused Clippy. Commit 668d7b4d2 repeats only the empty
continuation header from 25a98cce9. Skip that pick when already integrated.

* Fresh v0 and v1 each schedule one parent start. The side effect records
  a UUID v4 and each SDK must send its own recorded value as the request ID.
  Only after success does the continuation carry StartedDeploymentWorkflow.
* A non-retryable mock limit failure closes the run without continuation.
  The failure comparison covers message, failure info and cause.
* A legacy version already marked started and a new revision 2 version
  both skip the side effect and activity. Force continuation checks the
  persisted arguments. Replay fails if it consults a live revision getter.

Run 52263741126 exposed the explicit zero retry maximum in Go. Run
52264509930 exposed ordering of older TemporalChangeVersion entries.
SDK v1.51.0 internal/internal_event_handlers.go getChangeVersions puts
the latest version first and iterates a map for the remainder. Compare
the first entry and the sorted remainder including duplicates, retaining
metadata and command order. Run 52265403976 passed replay before lint
caught the legacy field access and unused import.

The SDK mock supplies activity outcomes. There is no deployment start,
shared queue polling, or production registration. Legacy drainage,
compute controllers, actual parent-start clients and full per-namespace
component dependencies remain separate work.
