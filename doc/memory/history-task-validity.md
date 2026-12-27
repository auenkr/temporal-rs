# IsWorkflowTaskValid across History owners

Pinned Go `service/history/api/isworkflowtaskvalid/api.go` treats missing,
started and stamp-mismatched tasks as successful false, but a closed run as
NotFound (`workflow execution already completed`). This differs intentionally
from the closed RespondWorkflowTaskCompleted message. Do not change shared
lease mapping to unify these RPCs.

`history_task_validity` starts on Go with an unpolled queue. Check schedule 2
before and after takeover, start 3, complete 4, signal 5, then compare stale
2 against pending 6. Terminate at 7 and repeat closed probes on a fresh Go
owner. Every probe checks exact execution bytes/version/next ID, shard range
and direct port 7234. The paired control replaces Go with Go. Invalid stamps
are synthetic, not a dispatch retry. No stale-cache injection or lease edits.

Actions: History workflow task validity takeover, artifact `history-task-validity`.
Runtime confirmation pending; the preceding completion-order tip is ab81709e.
