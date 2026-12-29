# Read-only Nexus target validation

On top of `12e7050fb`, runtime `26de1d481` adds the local
`ValidateNexusEndpointsActivity` to the scoped default registry alongside
protected-name validation. The server supplies its Nexus endpoint manager
through the list-only `EndpointPages` interface. The scoped builder now
requires this reader alongside metadata and the current cluster. It rejects
manager construction errors. No stock namespace guard, deletion workflow,
remote activity registration or mutation provider was enabled.

[Actions 52479529128](https://github.com/auenkr/temporal-rs/actions/runs/52479529128)
at `b9ce88b704b4b66c99c990c8f99b9de5136ea930` checked the worker-batch
server and compared pinned Go `6f1263af4e13f70502187053004d4680d582e043`
with the Rust local executor. Artifact 18127725967 contains both identical
JSON traces and the applied runner formatting patch.

| Cases | Observed calls and outcome |
|---|---|
| Empty, bypass | One empty page or zero reads with bypass enabled. Both succeed. |
| First match, second match, sparse pages | Stop after 1, 2 or 4 calls. Non-retryable FailedPrecondition names the matching endpoint. No following error page was read. |
| Miss, case difference | Four pages including external and missing specs, or a single mismatched ID. Both succeed. |
| Empty ID and external target | Go's chained getters return an empty worker ID, so an empty input ID compares equal. Rust now returns the same FailedPrecondition. This checks the isolated predicate only. |
| Unavailable, NotFound | Fail on page 1 or 3. Preserve retryable wrapError, namespace-qualified message and typed retryable cause. |

Requests kept last-known table version zero despite response version 87.
The harness changed page size from 2 through 5 between calls and compared
opaque tokens containing zero and 0xff. The binding reads the bypass flag
per invocation and size per page. An out-of-range i64 size maps to the
persistence manager's rejected negative-size path. The differential covers
representable sizes only.

The Go SDK test registry dispatches by method name. Rust checks local marker
type and terminal command with one attempt to expose retryable failures.
Both use synthetic endpoint pages. This does not exercise live storage,
production retries, or the parent deletion workflow. The next read-only
reclaim dependencies include namespace cache refresh interval and visibility
checks. Stock startup remains disabled.
