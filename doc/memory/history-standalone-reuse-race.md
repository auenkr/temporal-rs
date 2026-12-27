# Two distinct starts after local standalone closure

The Rust empty-run cache key serializes local starts. UpdateCurrent also checks previous run, last write version and Completed in SQL. The second caller should see a running incumbent rather than replace it. The guarded reuse pick alone still returns an unsupported conflict for that path. Pinned Go maps FAIL to AlreadyExists with the winner's request ID and run ID.

Two warmed Frontend connections release distinct ALLOW_DUPLICATE / FAIL requests at a shared barrier. Either can win. Require one eager token, one exact typed rejection, only two total retained runs, the winner current, unchanged SQL on winner replay, and the prior token fenced before and after winner completion. This tests overlapping client submissions, not forced database lock contention. No cross-cluster claim.

Baseline 52132119618 at 8ad031f67: Go returned AlreadyExists with the winner's identifiers and unchanged replay. Rust returned Unimplemented `standalone activity ID conflict policy` with no details. Production pick e5f29403e handles only a distinct request against a running incumbent with FAIL, after same-request deduplication. It returns the pinned message and ActivityExecutionAlreadyStartedFailure with the incumbent create request ID and run ID. No change to closed replacement, other conflict policies or replication.

Paired Actions run 52133926260 passed at 6627b3971fb543f94d192403892baa53a573ebfd with the baseline assertions unchanged. Both columns logged `conflict=AlreadyExists replay=unchanged`. After sequential reuse 65a0e8415 and token fixture 87c5f6ff6, take production e5f29403ed5dd16c922cc43c051eb186f541a0c4 and race fixture fc1f63aa6. This result excludes the pending queued-task swap comparison.

## M2 integration boundary (source inspection)

Retain M5's distinct-run resolver (991fb9192 lineage) before adding its completed-incumbent patch 30cb3be46. Apply local 65a0e8415 only once after verification (3066757c4 is the same delta). There is no semantic ordering dependency between the two method bodies. Both touch `engine/standalone.rs`: keep one existing `WorkflowExecutionState` import, add `ActivityIdReusePolicy`, and retain M5's `Import` and replication types. Do not replace the whole file: the M5 snapshot alone has older eager-only admission and lacks the retry timer path.

Both hold the empty-run pointer lease and use the existing UpdateCurrent previous-run/version and completed-state guard. No new shared helper. Local `start_standalone` deduplicates before reuse, allocates a fresh run, and persists Active with `check_run_already_exists=false`. Replicated `resolve_activity_runs` validates incoming ownership/version, imports an externally assigned run and persists Passive with `check_run_already_exists=true` over completed state. Keep its running-loser termination path separate. This is not combined-tree runtime evidence; race run 52132119618 targets the local path only.
