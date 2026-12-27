# Pending updates and stale task completion

At 68ee3ba3c the queue_executors speculative timeout case ignored the
pending update error. The peer trace discrepancy was real. At 47c209a38
only the assertion changed. Workflow 52062730448 job 160979286936 passed
all-Go and Rust Frontend, then the isolated Rust History swap returned
NotFound "workflow execution already completed". Pinned Go returned
NotFound "workflow update was aborted by closing workflow".

The first task finishes without commands. Submit an update waiting for
acceptance. Poll the speculative task, check its message and persisted
history length of four, withhold the answer and poll its replacement.
After both polls have delivered the update, submit the stale token, expect
NotFound, then close with the replacement token without accepting the
update. Verify the waiting caller gets the closing error, one task timed
out and one completion was recorded. This orders the calls without a
sleep to guess whether the request reached History.

Go service/history/api/respondworkflowtaskcompleted/api.go sets
releaseLeaseWithError=false on stale tokens. Dropping a Rust cache lease
without release discards its context including unaccepted updates, so a
waiter can see a registry abort and its retry can find a closed workflow.
77c302f67 releases the unchanged lease on start or version rejection.
fee9cf947 also keeps ab81709e5's located lookup and checks closed state
before task validation. Deleted workflow lookup errors still propagate.

## Keep the deletion failure separate

52062755989 job 160979369890 at 77c302f67 printed the expected typed
update error on all-Go, Rust Frontend, Rust History, Rust Matching and
Rust Frontend plus History. The last configuration failed closed deletion.
Artifact 17958412571, rust_frontend_history-logs/02-history-rust.log,
shows task 1048634 for bd5987e8-0583-4afb-bde4-58180e6ae982 blocked
on absent checkpoint state at 05:57:05.988 UTC and +3.654, +9.628,
+18.222 and +30.737 seconds. Even a checkpoint immediately after the
last observation would leave 14.263 seconds of the 45 second assertion
window. The next retry takes at least 18.225 seconds (3 × 1.5⁵ × 0.8).
No failed checkpoint write was logged. This is the same dependency window
as 52049840952, distinct from the checkpoint write failure jitter.
Retain the original Describe and visibility checks. The isolated
history_update_close selector runs the same speculativeTimeout function.

## Paired verification

Run 52066137947 job 160990050424 at 8bfa95f2c passed the dedicated
history_update_close scenario with pinned Go peers and only History
replaced. The observed errors were "Workflow task not found." and
"workflow update was aborted by closing workflow" on each side. The two
runs took 2.060 and 2.091 seconds. Full queue_executors debug run
52065979049 job 160989594865 at fee9cf947 printed the same pair nine
times and passed all nine combinations, retaining the 45 second deletion
budget. The earlier miss remains valid evidence of checkpoint timing.

Nine paired scenarios passed 52065973569 on fee9cf947. All ten including
signal removal passed 52066596481 job 160991519570 at c25f5ba0f. This
covers the merged closed-state guard with task validity and completion
ordering. CI at fee9cf947 failed clone_on_copy and three gofmt checks.
2ce52da0e removed the redundant history transition clone and formatting
workflow 52067297354 produced 7c46c8f51.
