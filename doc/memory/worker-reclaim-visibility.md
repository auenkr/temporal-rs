# Shared Worker visibility reads

On base `e163fa6df`, [Actions 52485037572](https://github.com/auenkr/temporal-rs/actions/runs/52485037572)
passed at `9289aa82f9269e62f18fdad13c4457374f1fc837`.
[Artifact 18129921960](https://github.com/auenkr/temporal-rs/actions/runs/52485037572/artifacts/18129921960)
retains both identical JSON traces and the runner formatting patch applied
in the follow-up. The worker-batch server check and isolation tests passed.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` used its SDK
registry. Rust checked local markers and terminal commands. The legacy
IsAdvancedVisibilityActivity returned true without querying. Each
CountExecutionsAdvVisibilityActivity made one call with the configured ID,
name and `TemporalNamespaceDivision IS NULL OR TemporalNamespaceDivision IS NOT NULL`.
Results were 0, 17, i64::MAX, retryable Unavailable and retryable NotFound.
Rust rejected a wrong ID, two wrong names and missing arguments without reads.

Global::with_reclaim_visibility accepts a ReclaimVisibility built from a
dedicated evals-reclaim-* namespace, ID and WorkflowCounter. It rejects
duplicate or mismatched bindings. Only the existing default registry gains
these local reads. The counter is a test double here. Store access, caller
headers, remote activities and workflow execution remain unverified.
No startup wiring, deletion provider or stock activation was added.
