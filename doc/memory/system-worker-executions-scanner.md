# Executions scanner workflow replay

Base `0e24c1c17`, Go `6f1263af4e13f70502187053004d4680d582e043`. The existing executions module was a read-only mutable-state validator. Go service/worker/scanner/workflow.go uses the same activity options and result handling as the task queue and history scanners. Call `scanner::executions::register_workflow` on a dedicated replay registry. It uses the existing register_scan helper and does not register an activity, start a workflow or change service wiring. Keep the inventory at two of seven scoped scanner registrations until separate service integration.

[Actions 52250038536](https://github.com/auenkr/temporal-rs/actions/runs/52250038536/job/161578939299) passed on `6f89c81fb`. [Artifact 18032191232](https://github.com/auenkr/temporal-rs/actions/runs/52250038536/artifacts/18032191232) contains success.pb, failure.pb and the runner-formatted Rust test used for that run. The notes commit adopts that formatted file.

Rust issued one schedule command, received a synthetic success or nonretryable failure and processed each full prefix on a cold run. It required one corresponding terminal command and replayed both 11-event histories. The pinned Go SDK executed the real ExecutionsScannerWorkflow against a single mock call per case, verified the failure message or success, checked the Rust schedule against pinned constants and replayed the same histories. The activity has no arguments, inherits the executions scanner queue, waits five minutes for pickup, has a 20-year start-to-close timeout and five-minute heartbeat. Retries start at ten seconds with coefficient 1.7, capped at five minutes with unlimited attempts.

These are synthetic histories generated from Rust commands, not server captures. Retry timing, cancellation, real activity execution, heartbeat recovery, shard enumeration, scheduling, repair and deletion remain untested. No server, persistence client or real scavenger is needed. Keep live registration disabled until activity behavior and safety have independent evidence.

## Build ID and schedule invariants

Branch `wip/m5-scanner-family` extends `f3dadb295`. Register build ID via `scanner::family::register_build_id` and pass one entry from `INVARIANTS` to `register_invariant` per isolated registry. M7 should retain the service inventory of two scoped slots out of seven. The other five workflows now have mock evidence only. No new service wiring, cron starts, database access or scavenging activities.

[Actions 52252164081](https://github.com/auenkr/temporal-rs/actions/runs/52252164081/job/161585751531) passed at `a913610a3` against the same Go pin. [Artifact 18033445280](https://github.com/auenkr/temporal-rs/actions/runs/52252164081/artifacts/18033445280) includes 12 synthetic histories, the Rust sources and formatted Go fixture. The notes commit retains the exact gofmt output tested on Actions.

* Two executions controls retained their original success and nonretryable failure behavior.
* Four build ID cases propagated the activity outcome with a six-hour start-to-close timeout, 30-second heartbeat and no explicit retry policy. With no input Rust emits the zero-valued Go struct. The Go mock receives an explicit zero struct for that comparison. The custom pair verifies page sizes 7 and 13 and IgnoreRetentionTime true via payload comparison only.
* Six invariant cases covered overdue next action, stuck open and unknown state. Each scheduled one no-argument activity with a 365-day timeout, 30-second heartbeat and ten attempts at fixed five-minute intervals. Each continued as new on the original workflow type and queue after success and after nonretryable failure. This tests retry options, not ten elapsed attempts or a running successor.

Run 52251299202 initially failed only the six Go invariant replays. Go's standalone WorkflowReplayer has no activity registration API. It emitted method names such as ScanStuckOpen instead of the aliases registered by service/worker/scanner/scanner.go. A replay-only outbound interceptor maps exactly those three names to the pinned activity constants. It leaves other names alone. Independent Go test environments register the real method aliases with mock responses and require one call. The recorded histories and Rust runtime were unchanged by this correction. Synthetic schedule events compare selected fields, not every SDK header or eager-dispatch flag.

## Scoped Global queue bindings

On `wip/m5-scanner-bindings` after `ea05fec1c`, `Global::bind_scanner` takes a closed Scanner variant and a mandatory activity callback. The isolated Global worker retains its dedicated evals- namespace check. Each binding adds one queue registry with that workflow and activity, the scanner caller and scanner worker settings. Duplicate binds fail without replacing the callback. Build ID accepts a single decoded input. Other scans require zero arguments. There are no automatic starters for these five queues.

[Actions 52253351226](https://github.com/auenkr/temporal-rs/actions/runs/52253351226/job/161589572072) passed at `dd384fe14`. [Artifact 18032687960](https://github.com/auenkr/temporal-rs/actions/runs/52253351226/artifacts/18032687960) contains runner-formatted sources and histories. The follow-up retains runner formatting and removes an unused Registry test import. The global unit test checked the service queue list after each addition and the one-second heartbeat throttle. The two baseline entries in this fixture are default and DLQ, neither a scanner. The binding test rejected temporal-system, checked duplicate rejection, invoked each mock once through local activity dispatch and rejected each wrong argument count before invoking the callback. The 12 remote-command histories used the bound registries and passed both replayers. This did not exercise network polling, live activity heartbeats or actual repair.

| Scope | Count out of seven pinned scanner workflows |
| --- | --- |
| Guarded task queue and history implementations supplied by server configuration | 2 |
| Additional Global registrations exercised with injected mocks only | 5 |
| Additional scanner queues enabled by default or started by this change | 0 |

All seven have a registration path across the two scopes. The server still supplies only the original two guarded activity implementations. Leave the five new queues unbound until executions has shard iteration, heartbeat recovery and safe repair policy, build ID has namespace and task queue paging, retention, visibility and Matching safeguards, and the three invariants have schedule queries, thresholds, tickers and cancellation. Verify start policy, restart, rate limits and target isolation separately before enabling them. The existing disposable-store checks remain unchanged.
