# Scoped System Worker restore registration

Branch `wip/m6-restore-dispatch`, base `8da7c5a95`, verified through
`b91c79b2fd7334e14e15a99dd5d67abde58bb22b`. See worker-restore-commands.md
for pinned Go command parity. The separate M3 live binding at 6c57dc23d
also touches Global and build_global. Do not stack its concrete with_restore
on this provider API. Adapting real clients would require preserving their
target namespace and store guards, checkpointing and cluster fences.

The worker-batch service builder accepts an optional RestoreActivities
provider. Normal build passes None. Supplying the provider requires a
configured global worker with a nonempty evals-restore- suffix. Global
registers the workflow and both required activity methods together on
default-worker-tq for that isolated namespace. There is no new automatic
start, CLI switch or live implementation. Providers own side effect checks.

Actions 52262002456, job 161617936211, artifact 18037225395 passed all six
service cases, four global tests including scope rejection, formatting and
Worker library Clippy. The disposable build injects a mock into the service
builder in place of None. The Go driver starts the workflow by name with
synthetic IDs, never via the restore API. Pinned Go Frontend, History and
Matching kept their PIDs. Rust Worker PID 9785 then 9921 matched workflow
task completions and activity starts in persisted history on each side of
a Worker-only restart.

* Success recorded refresh, stats memo, completion activity and final stats.
* Non-retryable refresh failure ended without memo or completion activity.
* Non-retryable completion failure followed the memo and successful refresh.

The test checked exact schedule inputs including version 9007199254740993,
attempt one, task counts and activity ordering. Initial run 52260335546
also passed before adding scope controls. The restart was between workflows.
No in-flight takeover, real retry checkpoints, restore state transitions,
live activity effects or default namespace registration are claimed.
