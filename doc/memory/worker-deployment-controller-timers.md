# Controller timers across worker replacement

Use the net delta after `a38e8d414` on `wip/dec30-controller-timers`. Select controller_timers in deployment-provision-live. It implies switching and scaling and excludes controller_interrupt. The existing controls remain available. No stock startup or shared queue edits.

[Actions 52627909636, job 162858629263](https://github.com/auenkr/temporal-rs/actions/runs/52627909636/job/162858629263) passed at `a2660d584`. [Artifact 18189184345](https://github.com/auenkr/temporal-rs/actions/runs/52627909636/artifacts/18189184345) includes the four binary histories and live.log. The formatting patch was empty. [Pinned source inspection](https://github.com/auenkr/temporal-rs/actions/runs/52626171898) used Go 6f1263af4e13f70502187053004d4680d582e043 and auto-scaled-workers 782664acf475. The first build, 52627055958, stopped before the live test due to a shadowed Rust function.

The fixture keeps Go workflow revision 3, isolated test-invoke and no-sync, Rust parent and version, Go Frontend, History and Matching, and a fresh PostgreSQL store. Only the private timer registry shortens the first stats deadline to 20 seconds. Each test poll requests another poll in 80 seconds. Both workers use the pinned minimum periodic validation interval of one minute. Go carries the stats deadline across continuation and restarts the validation timer in the new run.

The outgoing worker completed the first workflow task in the continued run, then stopped before the poll deadline. History recorded a timer fire while the queue had no worker. The replacement resumed that same run, processed stats and then periodic validation. Each timer pair produced exactly PullStats and ValidateSpec on the incoming worker, one validation signal, two replacement timers and zero worker registrations. The test checked retry limits of one and three respectively, an unchanged spec and conflict token, an advancing poll deadline and a newer successful validation timestamp.

| Handoff | Simulated poll counts after firing | Closed history |
| --- | --- | --- |
| Rust to Go | primary 1 | rust-switch-patch.pb |
| Go to Rust | primary 2, secondary 1 | go-switch-remove.pb |

The primary counter survived the intervening add and continuation. Public add, patch and removal produced one completed scaling activity and one scaling summary each. Total summaries including validation were 4, 3 and 2. Go and Rust independently replayed all four closed histories.

The local stats provider returns per-group counters and no scaling actions. The test establishes timer dispatch and state continuity without external provider effects. It does not exercise real capacity changes, failed periodic checks, simultaneous timers, overdue deadlines at continuation, or provider interruption during timer handling. See [interrupted registration](worker-deployment-controller-interrupt.md) for the separate lost-ack case.
