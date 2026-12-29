# Worker startup system namespace check

Base `31e80313f`. This addresses the metadata verification prerequisite
in the [stock Worker inventory](worker-watermarks.md).

Go `6f1263af4e13f70502187053004d4680d582e043` in service/worker/service.go
starts the membership monitor, calls ensureSystemNamespaceExists and only
then starts the scanner and managers. It uses GetNamespace by name with
no ID. It distinguishes NamespaceNotFound from all other lookup failures.
It does not validate the returned namespace ID or state.

Rust common startup initializes system namespaces in startup/mod.rs.
A successful initialization call does not establish that the Worker can
read the row. startup/running.rs starts shared resources and then invokes
Worker::start before serving the listener and joining membership. The
new check uses the Worker's persistence manager after the duplicate start
guard and before manager registration, replication task spawn and serving
health. It inherits the manager's retry policy and the enclosing service
startup deadline. It never creates or repairs a namespace. Failure returns
a startup error with the Go reason and underlying persistence detail. Go
uses fatal logging. The comparison captures the reason before that difference
in process handling.

## Test boundary

The pinned Go test calls the real service method with a recording metadata
manager and fatal logger. Rust uses its real MetadataManager over a recording
store with retries disabled. Present, missing, unavailable, deadline and
invalid record outcomes compare the lookup key, call count and decision.
Go receives an error for the invalid case. Rust decodes a malformed blob.
A separate Rust control rejects failure to construct the metadata manager.

The process fixture uses the scoped Rust Worker binary on loopback and a
fresh disposable PostgreSQL schema. A BEFORE INSERT trigger suppresses
only the temporal-system row so common initialization can finish while the
Worker lookup fails. Removing that trigger restores ordinary initialization.
The global selector points at absent evals-preflight. No SDK task ownership
is expected. Only the system namespace should exist after the positive case.

## Verified evidence

[Actions 52533272283](https://github.com/auenkr/temporal-rs/actions/runs/52533272283)
passed on `d77bc24da83c90b4a7008d325896408cbaf29542` after runner formatting.
Artifact 18150327596 includes the matching five-row decision traces,
both process logs, Go pin, revision and formatting patch. Only the present
case succeeded. Missing produced the dedicated missing-namespace message.
Unavailable, deadline and invalid data produced the generic verification
failure. Each fixture made one lookup by name.

With the trigger installed, the Rust process exited unsuccessfully with
`failed to start service worker: temporal-system namespace does not exist`
and the namespace table remained empty. After removing the trigger the
named Worker health check returned SERVING. SQL showed only temporal-system
and zero workflow executions. The positive probe then terminated the process.
This does not exercise graceful drain or compare live Go startup.

## Integration boundary

Take only the module declaration and verification call in services/worker.rs
with services/worker/system_namespace.rs and its tests. No dependency on
migration providers or changes to namespace selectors, activation, startup
order outside Worker::start or shared queue polling. A healthy scoped
process still does not prove ownership, per-host global lifetime, complete
provider registration or task readiness. Stock startup remains disabled.
