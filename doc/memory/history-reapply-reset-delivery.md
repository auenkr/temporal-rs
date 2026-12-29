# Worker delivery of reset updates

[Actions 52585515137, job 162713243619](https://github.com/auenkr/temporal-rs/actions/runs/52585515137/job/162713243619)
passed at `897e0d4c6` over `7954572f1`. Manual **History direct ReapplyEvents**
input `reset_delivery=true` includes the remote update checks and keeps
the original disposable Actions and global namespace guards. This run used
Rust then pinned Go History with Go Frontend and Matching, 20 direct RPCs,
10 admission SQL snapshots, 4 completion SQL snapshots and formatting.
The independent close option was off. No service edits were needed.

After resetting a terminated execution with remote acceptance 11, send
another acceptance 12 with the same update ID. Poll the unique task queue
through the public worker API. Both owners delivered the request in the
REAPPLY admission at event 5, with task started at 7 and zero protocol
request messages. This matches pinned Go service/history/workflow/update/update.go
Send for admissions reconstructed from history.

The worker returned acceptance and completion in one task. Both histories
showed task completion 8, acceptance 9 referencing 5 without a second
payload, and completion 10 referencing 9. SQL contained one update, completion
10 in batch 8, next event 11 and no pending workflow task. After remote
acceptance 13 and a public UpdateWorkflowExecution retry for that ID, the
client got the same completed outcome and reset run reference. Full history
was identical and both owners kept SQL row version 5. Original terminated
history was unchanged.

This exercises the worker protocol directly. SDK replay, poll loss, a
restart between admission and completion, and unrelated pending updates
remain outside this check.
