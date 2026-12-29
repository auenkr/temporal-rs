# Scoped protected namespace validation

Runtime `6cfc4b126` on the combined `a53f9a826` tree adds one local activity
to the default queue when Global has deletion metadata. It uses the same
one-string local-only decoder as the other metadata activities. The bound
`worker.protectednamespaces` property is read on each invocation. A match
returns non-retryable FailedPrecondition and the exact Go message. A miss
returns no payload. No deletion workflow, remote activity queue, startup
selector or namespace guard changed.

[Actions 52477968167](https://github.com/auenkr/temporal-rs/actions/runs/52477968167)
at `3d2e81b20afde12e886ccceb5fccc94d371fd844` passed with pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Artifact 18126387285 contains
both identical JSON arrays and the runner formatting patch subsequently
applied to the Rust test. The comparison uses the real Go component's
local activity object and SDK test registry, invoked by method name.
Rust uses the same registration function as Global, an in-memory dynamic
config client, and the offline workflow task executor. Each Rust case
requires a LocalActivity marker naming ValidateProtectedNamespacesActivity
and an appropriate terminal command. The separate local-only argument
test also passed.

All twelve rows agreed on name, input, failure type, retryability and
message. Four exact matches were denied. Eight misses succeeded, including
case, suffix, trailing-space, literal wildcard and Unicode normalization
differences. Reusing the registry while adding, removing and re-adding
protection caught stale configuration. The temporal-system string is only
an input to this predicate. The parent workflow separately rejects the
system name or ID before this activity.

The SDK test dispatch does not compare serialized Go markers or exercise a
live poller. The next unresolved read-only gate is ValidateNexusEndpointsActivity,
including target ID, pagination, configuration bypass and store failures.
Parent, reclaim and execution-deletion registration still require complete
providers. Keep stock startup disabled.
