# Direct History long polls across takeover

Pinned Go 6f1263af routes GetMutableState and PollMutableState through
GetOrPollWorkflowMutableState. The handoff scenario already checks immediate
polls below the next-event boundary and on closed runs. This scenario instead
sets the expected ID equal to the running execution's persisted next event.

The fixture configures a four-second History timeout below the eight-second
direct RPC deadline minus Go's one-second buffer. Both calls must succeed with
unchanged state in 3.5–6 seconds, not return DeadlineExceeded. A mismatched
version item must produce the pinned CurrentBranchChanged status and details;
a different token alone is not a reliable branch mismatch.

After replacing History, recheck the same branch, start both calls, reject an
early return, signal at 500 ms and require progress before 3.5 seconds. Each
response must carry a version boundary matching its own next ID: the signal
and workflow completion can generate different notifications. Check final
workflow result and SQL range/next ID growth. The Go control restarts twice;
the mixed case exercises Rust -> Go and Go -> Rust on separate open runs.
No in-flight RPC is expected to survive process replacement. Timing provides
external evidence of blocking, not an internal notifier-registration barrier.

Actions workflow `History mutable long poll` retains `history-mutable-poll`.
Require two idle and two wake samples per method per side, plus both manifests.
These expectations await runner verification.

Run 52059750732, job 160969825989 failed during Go compilation before the
comparison. At 6f1263af `NewCurrentBranchChanged` returns `error`, not the
concrete pointer. Check the type before assigning the last transition and
calling `Status()`. Retain the full protobuf comparison for both methods.
All sticky scenarios compile this package even when the poll scenario is not
selected. Only runs on descendants of this correction can verify them.
