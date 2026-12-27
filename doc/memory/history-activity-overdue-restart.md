# Activity retry and ScheduleToClose overdue at restart

Prepared separately from expiration control 3dd7270e (Actions 52070429641). No execution result yet.

Go `timer_queue_active_task_executor.go` and Rust `engine/activity.rs` check pending attempt state before retry dispatch, not a separate absolute close deadline. Ordering within the activity timeout sequence does not order an independent retry task against the timeout executor. A Matching enqueue before timeout is possible; this probe does not assert a dispatch winner.

On fresh paired databases, fail attempt one, leave attempt two unpolled, stop History, and require both persisted timer payloads before retry (30s) and unchanged after original close (50s). Ignore stale first-attempt timers. Reject tight timing rather than infer ordering. Restart the original History binary with Go peers, require a single ScheduleToClose timeout with the original failure and no pending activity, then reload the identical history under Go. This checks durable outcome, not worker acceptance under concurrent polling. Run only the overdue mode on this branch when released for Actions.
