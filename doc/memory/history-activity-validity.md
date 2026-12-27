# Workflow activity validity

Branch `t3/history-activity-validity` extends `d4949f7cc` without changing Rust.
The combined workflow selects only `history_activity_validity` on this branch.
Go `6f1263af4e13f70502187053004d4680d582e043` is the baseline and supplies
Frontend, Matching and Worker in both legs. Each leg has fresh databases.

The Go predicate in `service/history/api/isactivitytaskvalid/api.go` checks
an unstarted pending activity and an equal stamp, not dispatch readiness.
Retry backoff and paused reset should therefore both return true. Each stage
also probes a wrong stamp and a non-activity event. Go takes over paused,
resumes and starts the activity; the original History takes over started,
completes it, then terminates the workflow. Completed activity on a running
workflow means false; closed workflow means NotFound with the exact Go message,
including after the last Go takeover. Started and paused handoffs must preserve
the stored stamp and scheduled ID. The runner compares 27 ordered direct RPC
records per leg, including IDs, stamps, booleans and status codes.

Actions result pending. Inspect `history-activity-combined` artifact logs before
attributing failures to Rust. This excludes standalone component references,
clock fencing, replication and failover. No local validation.
