# Completed update retries

Pinned Go `service/history/api/updateworkflow/api.go` checks closed runs before callback validation. On running runs `validateCallbacks` exempts completed IDs: the caller gets the original outcome synchronously, without attaching anything. Rust consults the registry and stored completion event before attempting callback registration.

The `update` eval calls History directly to isolate this rule from Frontend callback URL policy. It retries the first ID with a fresh request ID and callback after a second update and again after close. Expect the original result (2, not 4), run, ID and completed stage. Existing history counts check for duplicate execution.

`history_handoff` replaces History (candidate → Go → candidate → Go) to retry completed IDs on open runs. It checks a higher shard range, unchanged next event ID, no callback nodes, the original result and one acceptance/completion pair. The all-Go baseline exercises restart only. The direct RPC does not check Frontend allowlists.

## Accepted but unfinished updates

The same swaps now also carry a second workflow whose SDK update handler waits for a release signal. Before replacement, after replacement and after a same-ID retry with argument 99, polling must show ACCEPTED without an outcome, one acceptance and zero completions. Releasing the handler must return the original argument 2 through both handles and as the workflow result, with one acceptance and one completion. A closed-run retry then reads the stored outcome. The SDK worker stays up; this tests History ownership loss, not worker restart.

Actions 51905167928 passed the Go control but exposed a transient Frontend dial refusal immediately after a successful direct read from replacement Rust History. Only the first post-swap acceptance check retries that specific loopback dial failure, for at most ten seconds; missing updates, wrong stages and event mismatches fail immediately. Actions 51908260140 passed the pinned Go baseline and mixed-service matrix on 09d4389e. No Rust lifecycle discrepancy was demonstrated. Earlier completed-only runs: 51901688239 (`update`) and 51903274976 (`history_handoff`).

## First callback registration

Go `MutableStateImpl.applyUpdateRequestIDAndCallbacks` preserves the request ID but skips new callback storage when `history.enableUpdateCallbacks` is false (default), CHASM is disabled, or CHASM callbacks are disabled. Rust used to reject the update itself. Actions 51910569261 exercised the default-off fix: the first request contains a callback, both same-request and fresh-request duplicates return the stored outcome across takeover, and the database still contains only a workflow root.

Only `evals/config/callback-handoff.yaml` opts in for the loopback fixture. On a plain workflow root Rust writes Go's `Updates` collection, `workflow.update` component, nested `Callbacks` collection, request-indexed callback nodes, attachment event reference and aggregate metadata. The last separator alone depends on whether the node is a collection member. A callback uses the update completion event's first result and close time, not the workflow close event. Existing persisted nodes are processed independently of the new-registration gate. The scheduler destination checks are unchanged.

Actions 51913140464 exposed the same transient Frontend dial failure after Go → Rust takeover. After reusing the bounded acceptance poll, 51914431586 passed the pinned Go control, seven service combinations and the explicit Rust History candidate on a7e3ba11. `callback_handoff` starts a blocked update through Frontend and repeats its request after replacement in both directions. SQL verifies one standby callback, then one successful attempt. HTTP verifies the result and request/run link while the workflow is open. A fresh-request retry after completion and workflow close must not cause a second delivery. This is not an exactly-once guarantee across a crash during HTTP acknowledgement.

## Additional registrations and mixed trees

Pinned Go `workflow.ValidateCallbackAddition` counts pending registrations alongside persisted root metadata. `AddUpdateCompletionCallbacks` appends under the update, not the workflow callback collection. Rust reserves pending count and bytes per distinct (update ID, request ID), buffers new attachments until acceptance, and persists attachments to an already accepted update before releasing the workflow. A retry of an existing registration consumes no additional capacity. A completed update returns its stored result without attaching new callbacks.

Actions 51921394006 on 04925aec passed `callback_handoff` for the Go control, seven service combinations and a separate Rust History candidate. The isolated fixture starts with a workflow callback, admits two updates concurrently via direct History RPC before polling, retries an extra pending attachment, then changes History owners and adds another attachment after acceptance. Both Go → Rust and Rust → Go preserved all original URLs, request IDs and aggregate count/bytes. At the fixture-only five-callback limit, retries succeeded and a sixth registration failed with FailedPrecondition. SQL and HTTP checks observed four successful update deliveries with the corresponding results while the workflow callback remained on standby, then one workflow delivery on close. History contained two acceptances, two completions and two options updates.

Full CI 51922150777 passed on f7548a75 after correcting the formatting and redundant clone reported by 51921167603.

## Terminal callbacks on the History integration base

On 984748389, integrate 3a95bff23 first (1c843daa9, Actions 52033690352), then 8200de11f (6dbccf409, 52033697141). Both `callback_handoff` comparisons passed. The latter checks validator rejection after a Go reset: only the reapplied update with a persisted component delivers a callback, without a link or timestamps. Ordinary speculative rejection does not. Closure before completion on either owner delivers `AcceptedUpdateCompletedWorkflow` with the workflow close time, without an update completion event. The fixture enables HTTP Nexus callbacks; registration remains off by default. This does not establish Rust reset production, handler destinations, crash-safe HTTP delivery, or toggling registration after acceptance.

## History ExecuteMultiOperation

Actions 52036536227 at 7c876e5e7 repeated the direct comparison and passed the public Go Frontend retry against each History implementation: one run, result 7, one update completion. The following formatting-only change uses runner output from 52037499091.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 passed the direct 7234 `history_handoff` control in 52034176300 while Rust returned Unimplemented. At 740f7fbef, 52034543976 passed all-Go versus only Rust History, including `success+exact-error`. Missing start request ID and empty update handler each returned InvalidArgument, with the sibling Aborted and its typed detail. PostgreSQL showed zero execution and current-execution rows after each failure. A new run returned 7, USE_EXISTING returned 14, and retries under FAIL returned the original 7 both before and after closure. Database mutable state showed both completions; history had exactly two acceptances and two completions.

Admit under the new run lease before writing the snapshot, retain the registry through commit, and release the current pointer before waiting for the worker. Never implement this as sequential start and update RPCs. Replacement uses the old mutation and new snapshot in one persistence request.

### Closing abort and terminate-existing contention

Focused Actions `history_handoff` with only History swapped, 52047558231: pinned Go passed all six modes, but Rust returned Unimplemented (unsupported update callback tree) instead of InvalidArgument on a malformed replacement. The workflow root is not serialized until commit. Validate against staged start callback metadata before that point, not an absent persisted root. Only the multi-callbacks namespace enables registration. Global enablement broke the independent default-off handoff in 52046271060.

52048601284 at d5d9f7e2b passed all six modes on both implementations with direct 7234 success and exact errors. An unpolled queue and observed ADMITTED stage hold the first request open. Terminating its existing run retries once and returns a new run. Replacing it with a second ExecuteMultiOperation, waiting for admission on that run and terminating again yields Aborted. With history.enableUpdateWithStartRetryableErrorOnClosedWorkflowAbort disabled the second abort stays NotFound. With history.enableUpdateWithStartRetryOnClosedWorkflowAbort disabled the first abort stays NotFound and there is no new run. Both settings default true. When the request itself started the run, closure returns start OK and update NotFound without another attempt.

PostgreSQL triggers in disposable Actions databases matched the old execution update, successor insert and current pointer change by transaction ID. A malformed replacement left the old run current and running. Replacement and successful retry each replayed the same outcome, with one completion, result 7, one linked HTTP delivery and one persisted successful callback attempt. This does not exercise a database commit fault, a process crash during delivery or arbitrary simultaneous writers.
