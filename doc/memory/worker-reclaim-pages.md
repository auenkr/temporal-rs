# Read-only continuation tokens on the scoped Worker queue

On `c4086148d`, [Actions 52501176076](https://github.com/auenkr/temporal-rs/actions/runs/52501176076)
passed at `e7a994579f1515f7667e19c63d0e14272a801a20` including the
worker-batch server check. [Artifact 18134689941](https://github.com/auenkr/temporal-rs/actions/runs/52501176076/artifacts/18134689941)
retains the matching traces and runner formatting applied in the follow-up.

The default Worker registry in pinned Go
`6f1263af4e13f70502187053004d4680d582e043` includes the local
GetNextPageTokenActivity from deleteexecutions. Its only provider call is
ListWorkflowExecutions. Rust adds an optional VisibilityPages reader via
ReclaimVisibility::with_pages before Global::with_reclaim_visibility.
The existing count-only constructor is unchanged. No startup call attaches
the reader. No delete activity, workflow or remote queue was added.

Go SDK registry and Rust local executor agreed on six cases with exactly
one list request each, matching ID, namespace, all-divisions query, page
size and nested base64 input. A null first token yielded 00ff80, followed
by 0100 and then an empty result. Explicit empty input remained distinct
from null. Both nil and empty Go outputs decoded to zero bytes. The Rust
probe checked binary/plain markers and matching terminal payloads. Go
results were compared as decoded bytes. Unavailable and NotFound preserved
their retryable type and message with one attempt in the probe.

Rust separately rejected duplicate page registration and blocked wrong
IDs, stock namespace and malformed base64 before listing. The providers
are recording doubles. Database pagination, caller headers, live polling
and stock activation remain outside this evidence.
