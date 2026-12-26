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

Scope: first HTTP callback registration on a plain persisted workflow root, not additional registrations on an existing tree, mixed workflow/update callback trees, concurrent callback-bearing admissions, or Nexus handler destinations. Unverified: failure payloads, retries of nested HTTP tasks, reset/reapply, and toggling registration after acceptance. Rejected updates with pre-existing callbacks and workflow closure without update completion are not implemented. No change to the default registration flag or scheduler destination policy.
