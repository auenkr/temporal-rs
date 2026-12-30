# Bounded no-sync invocations after controller replacement

Use the net delta after `93ee00b2d` on `wip/dec30-controller-actions`. Select controller_actions in deployment-provision-live. It implies timers, switching and scaling, and excludes controller_interrupt. The previous [timer control](worker-deployment-controller-timers.md) remains available. The action registry and provider are private to the disposable fixture. Stock startup and queue selectors are unchanged.

[Actions 52631127426, job 162869490168](https://github.com/auenkr/temporal-rs/actions/runs/52631127426/job/162869490168) passed at `ad4548017`. [Artifact 18190464236](https://github.com/auenkr/temporal-rs/actions/runs/52631127426/artifacts/18190464236) contains bounds.json, four controller histories, live.log and two exclusive invocation receipts. Source inspections [52630008757](https://github.com/auenkr/temporal-rs/actions/runs/52630008757) and [52630468580](https://github.com/auenkr/temporal-rs/actions/runs/52630468580) used Go 6f1263af4e13f70502187053004d4680d582e043 and auto-scaled-workers 782664acf475. An earlier malformed workflow selector failed before runner allocation.

The Go stats activity calls the pinned no-sync ProcessMetricsPoll with simulated queue metrics. The Rust activity uses the same fixed rule. The backlog must exceed two after a five-second cooldown, or remain positive after a ten-minute worker lifetime. Dispatch-rate suppression is off. Eight Go results matched Rust for zero, below threshold, at threshold, above threshold, large backlog, cooldown, lifetime and future timestamp cases. Rust also checks the exact millisecond boundaries.

| Timer handoff | Input and observed decision | Receipt |
| --- | --- | --- |
| Rust to Go | Primary backlog 3 produced one InvokeWorker | eval-local.invoke |
| Go to Rust | Primary backlog 2 preserved its timestamp. Secondary backlog 1000000 produced one InvokeWorker | scaling-add.invoke |

The stats timer fired with the previous worker stopped. Each replacement completed PullStats, InvokeWorker and ValidateSpec in that order. The invocation had a two-minute start-to-close timeout and a two-attempt maximum. Each test provider required the first attempt and exclusively created a receipt containing the current run ID. The count was two across both handoffs. The primary poll count advanced from one to two. The secondary count reached one. Public add, masked patch and removal each produced one scaling summary. Both SDKs replayed all four closed histories.

The provider writes local receipts only. There is no external capacity change. Scope excludes worker-set resizing, dispatch-rate suppression, arbitrary configurations, failed invocation recovery and in-flight provider handoff. The fixture rejects duplicate or unsupported actions. Malformed Go action handling remains outside this comparison.
