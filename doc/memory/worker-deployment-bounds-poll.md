# Stats polling after controller bounds changes

Select bounds_poll alone in the manual deployment-provision-live workflow. Use the net delta after `cd8ed66e0` on `wip/dec30-bounds-poll`. This extends [registration coverage](worker-deployment-resize-bounds.md) with a separate timer-driven fixture. It starts at one worker and skips the stale retry preparation. The earlier registration case remains selectable.

[Actions 52735427797](https://github.com/auenkr/temporal-rs/actions/runs/52735427797) passed at `31000b4d4` with Go `6f1263af4e13f70502187053004d4680d582e043`. [Producer 163215209463](https://github.com/auenkr/temporal-rs/actions/runs/52735427797/job/163215209463) ran the existing eleven sizing vectors and packaged [one build](https://github.com/auenkr/temporal-rs/actions/runs/52735427797/artifacts/18234178397). [Go 163219400769](https://github.com/auenkr/temporal-rs/actions/runs/52735427797/artifacts/18234846858) and [mixed 163219400825](https://github.com/auenkr/temporal-rs/actions/runs/52735427797/artifacts/18235655577) produced identical polls and provision.sha256 files. The follow-up commit applies formatting from the tested checkout.

| Poll | Bounds | Simulated demand | Prior plan | Desired and observed | Stats resize writes |
| --- | --- | --- | --- | --- | --- |
| 1 | 3–4 | Idle | 3 | 3 | 0 |
| 2 | 1–2 | High | 2 | 2 | 0 |
| 3 | 1–4 | High | 2 | 4 | 1 |
| 4 | 1–4 | Idle | 4 | 3 | 1 |

High demand used arrival 100, processing 4 and backlog 1000. The pinned Go algorithm received the current scaler configuration over the fixed test settings. Rust used the configured bounds in its rate calculation. Each poll preserved the spec and successful validation state and advanced the next deadline. The driver checked the persisted poll counter, plan and independent capacity file. Five registration writes were recorded separately from the two stats writes. History checks required the exact activity sequence, including no resize activity at either limit.

Both arms bootstrapped on Rust. Successive Go workers handled the control polls and successive Rust workers handled the mixed polls. A final Go reader recovered three workers in the original chain. Both SDKs replayed all six closed runs per arm. This checks replacement at continuation boundaries with three allowlisted configurations, accelerated timers and a file-backed provider. It does not cover an interrupted configured poll, arbitrary provider inputs or production activation. Stock startup guards are unchanged.
