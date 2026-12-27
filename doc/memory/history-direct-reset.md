# Direct ResetWorkflowExecution conflict and retry evidence

Prior reset_handoff calls the SDK. This lane calls History directly on 7234
with retries disabled. Pinned Go `service/history/api/resetworkflow/api.go`
checks the base finish boundary before comparing the **current** execution's
create request ID. A, B, A against the original base must therefore create
three distinct forks, whereas each immediate replay returns the current run.
Finish IDs 1 and 999 must fail even with a matching request ID.

The fixture decodes SQL version-history branch tokens, execution state and
the fork batch at node 4. It checks the root ancestor [1,4), failed-task
base/new linkage, branch and execution counts, current pointer and termination
of the displaced run. Retries and History replacement must leave execution,
pointer, tree and node rows unchanged. A new Go owner retries, completes the
last branch, then retries the request on the closed current run.

One paired Actions job on `t3/history-direct-reset`, artifact
`history-direct-reset`. Runtime evidence pending. Conflicts are ordered, not
concurrent. No import, replication or production implementation edits.
