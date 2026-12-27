# History time-skipping poll

`wip/m3-history-time` starts at `984748389`. Go `6f1263af4e13f70502187053004d4680d582e043` defines the handler in `service/history/api/polltimeskipping/api.go` and projects persisted fields in `service/history/workflow/timeskipping.go` (`ToFastForwardInfo`). Actions `52036126754`, job `160893887001`, passed on `6789b1cc572a2dc3a868cc4c97b10cdd201a2c69` with formatting, the Rust precedence test and `EVALS_SCENARIO=history_time`.

## Test boundary

Run `history-time.yml` on Actions. Each side uses a separate disposable PostgreSQL database. Pinned Go starts and persists three workflows in `frontend-pause-enabled` before the observation window. One finishes a 30-minute virtual fast-forward and then completes by signal. Two have unpolled workflow tasks, one terminated and one still pending. A fourth ordinary workflow exercises absence of fast-forward info. History restarts on the same store, using Go in the control and Rust in the candidate. Frontend, Matching and Worker stay Go. The Go client overlay records the peer of completed RPCs. `history-baseline.py` checks process identity and ownership of 127.0.0.1:7234 before and after the window.

Run `52035291080` showed that ring membership and a successful direct History call can precede Go Frontend reconnecting. Check DescribeWorkflowExecution on the ordinary run through 127.0.0.1:7233 before opening the window. Keep the exact measured counts.

- Eleven direct History calls per side include seven OK responses and four full InvalidArgument status comparisons. Cases include missing and malformed namespace UUIDs, a missing workflow ID and an invalid run UUID.
- Six Go Frontend calls reached History per side. The matching ID returned completed, execution ended or poll timeout under a one-second namespace budget. A different ID took precedence in each case. The disabled namespace returned PermissionDenied without forwarding an extra poll.
- Each response was compared as a protobuf against its own Go seed, retaining the exact target timestamp. Decoded SQL execution info agreed on target, duration, ID and completion. Execution data bytes, next event ID and CHASM metadata stayed unchanged across takeover and polls. Shard range increased.

## Implementation limits

The read uses a low-priority workflow lease, rechecks the current pointer on closed runs, subscribes before reading persistence and releases the lease before waiting. Rust uses the per-run event notifier with a one-second fallback for current-pointer changes and shard shutdown. Go has a dedicated workflow-wide fast-forward notification stream. Reset and disabled-state precedence are unit tested. The paired fixture does not induce an in-flight reset, continuation or ownership loss during a pending poll. Existing mutation guards for time-skipping runs remain in force. The verified scope is polling Go-created state. Rust creation, virtual timer advancement and mutation of these runs remain separate work.

The standard `history_handoff` run `52036166506`, job `160894011542`, also passed at the same code SHA. Its direct inventory reports 56 overrides and nine observed methods. PollWorkflowExecutionTimeSkipping was an OK pair for the ordinary execution with a missing fast-forward.

## Local History writer comparison

`wip/m3-history-time-writes` adds the `history_time_write` selector to the History time skipping workflow. Use a fresh PostgreSQL database per side. Only History changes between runs. The Go Frontend at 7233 forwards to History at 7234. The writer window ends before restarting with a fresh Go History process. The reader checks both persisted rows before signaling the open execution.

The bounded path uses `system.workflowTimeSkippingEnabled` for the namespace and the configured accumulated duration cap. The default remains off. A workflow clock adds the persisted offset while scheduled queue deadlines and storage accounting use physical time. A transition advances by its target minus the event timestamp. Regenerate timers after advancing so the physical queue can wake an already due virtual timer. A pending workflow task prevents automatic advancement. A matching fast-forward deadline can still disable skipping without moving the clock.

Scope is local single-run execution with an explicit fast-forward. Propagated state, retries, cron, delayed starts, children, external work, pause, component work, continuation, timed history rebuild and updates to the skipping configuration remain guarded. No Worker or Frontend runtime changes. The comparison covers a waiting workflow reaching a 30-minute bound and a workflow completing a ten-minute timer before the same bound. It checks transition attributes, timer linkage, persisted offset, polling, Describe and Go readback. This does not establish general time-skipping support.

Actions 52038244544 and 52038827702 verified the initial writer and fresh Go takeover. Job 160902522461 also verified the Describe projection, Go Frontend forwarding and physical timer test. The extended fixture restarts the same implementation first, verifies the replacement executable and PID, then repeats with Go and signals the still-open workflow. Both history sequences must match across all three observations on both sides.

Verified `f6d87263a687a24c93d1187a1f8f963af2470912` in Actions 52039842817 job 160905762249. Formatting passed, History library 462 passed and 7 ignored. `history_time` and `history_time_write` passed on both sides. The Rust writer PID 11256 restarted as Rust 11352 then Go 11405. All three observations matched the Go control, with five events through the bound and eleven through timer completion. Go finished the open run after takeover. Independent `history_handoff` 52039871998 job 160905861946 also passed on both sides at the same SHA. These checks used PostgreSQL and Go peers only.

## Timed retry and continue-as-new

The separate `wip/m3-time-chain` branch builds on the single-run writer. Go control 52042385969 job 160913909416 at 502451396 used the pinned implementation with PostgreSQL and `history_time_write`. Both first runs fire a two-minute timer before closing. The successor inherits the effective config, elapsed skip duration, session count and original absolute target. A new 30-minute budget would be incorrect. Continue-as-new reaches three cumulative transitions after a four-minute successor timer and the final advance. Workflow retry reaches four because it first skips a three-minute backoff before scheduling its first workflow task. Go reread both SQL rows in each chain on two restarts and signaled the successors to completion.

Run 52043075901 job 160916151844 passed both scenarios and restarts, then failed its aggregate trace count. The Rust window contained six successful Frontend starts, with no workflow IDs to distinguish the four probes from other traffic. The overlay now records IDs for Start and Poll only in `history_time_write`. Require all four IDs to be polled and each to have exactly one successful start at the History peer.

Verified `9993db72360f694e44eb8fa06f7fdee897144489` in Actions 52044806421 job 160921758233. Formatting passed and the History library reported 462 passed and 7 ignored. `history_time` and `history_time_write` passed on PostgreSQL with Go Frontend at 7233, History at 7234 and Go Matching and Worker. Each side produced 18 matching observations across the original process, a same-implementation restart, and Go takeover. Rust PID 16364 restarted as Rust 16513 then Go 16565. Four distinct successful fixture starts and polls were verified. Both successor runs completed by signal after takeover. Ordinary `continue_as_new` also passed in 52044852917 job 160921912549.

The chain extension covers bounded local workflow retries with finite attempts and continue-as-new. It does not add cron, initial delayed starts, unlimited retries, inherited child state, activity retry skipping, config updates, replicated workflows or timed event replay. The tested retry is an application failure with a three-minute backoff. Run-timeout retries and multi-cluster behavior have no evidence here.
