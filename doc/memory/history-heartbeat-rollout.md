# Heartbeat rollout: live reload versus a send-time recheck

Source review on deacedc6, Go 6f1263af. No runtime result or production edit.

Both embedded templates take `DYNAMIC_CONFIG_FILE_PATH` and hard-code a 60s
poll, not a poll-interval environment variable. Explicit file clients accept
intervals >=5s and use modification time. Rust `startup/mod.rs` constructs the
file client when configured; `temporal-dynamicconfig/src/setting.rs` resolves
`Property::value` through the current client. Capturing a property at startup
does not freeze its value. Both namespace keys default to 0 percent and 600ms.
Rollout uses namespace, NUL, workflow ID, not run ID or worker identity.

Go `service/history/workflow/workflow_heartbeat_notification.go` checks before
building the post-commit snapshot and again synchronously at Send entry, not
inside the goroutine. For Updates `api/updateworkflow/api.go` prepares during
ApplyRequest and sends from OnSuccess before long polling. A disabled first
check leaves no snapshot; a disabled second check vetoes an existing snapshot.
Go reads timeout inside the goroutine after request construction. Rust
`services/history/heartbeat.rs` checks once at notification (commit or clean
lease release), then reads timeout before spawn. Metrics c46c41df retains this
ordering. A refresh during construction can miss the Go veto; an enable between
Update preparation and release may also differ. Neither side promises to cancel
an already dispatched RPC. No evidence yet warrants changing production.

The optional `heartbeat_reload` input defaults off. On disposable Actions each
owner gets a private copy of the original YAML. After all 13 controls, start
capable tasks in both namespaces, swap namespace constraints atomically (including
the 2s deadline), and wait 65s within 110s tasks. Originally disabled must now
deliver the exact old task token with a Matching deadline above the 600ms default;
originally enabled must not dispatch. Require both markers per leg, two signals,
linked close and no durable outbound rows. A delayed poll or exhausted three-minute
scenario budget fails the probe; the delay itself is not proof of refresh.

This distinguishes startup/task-start snapshots from live input-time settings.
It does not hit the narrow double-read race. For that, use controlled settings
at snapshot and send boundaries, not a timed file write or a Matching stall
(already past both checks). Keep this slow probe separate from the token run.

## Live run evidence requirements

On top of 1e18757d, each held-task observation is preceded by a distinct fresh
capable task in the formerly disabled namespace. Both canaries must deliver one
matching token and expose 700–2100ms remaining at Matching (not the 600ms default)
before proceeding. The same History process reads both constraints from the one
atomically replaced file. A failed canary stops the leg rather than treating a
stale configuration as suppression. Require the two `canary-before=` and two
`reload=` lines exactly once per owner in addition to all 13 original lines.
Run requested, not verified. This is ordinary live reload, not a forced refresh
between Go's two rollout reads. No change to production or polling intervals.
