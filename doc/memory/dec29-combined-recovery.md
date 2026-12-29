# Recovery integration candidate

The frozen base is `9500695cd`. [Run 52578841989](https://github.com/auenkr/temporal-rs/actions/runs/52578841989) covers that base only. This branch combines the following focused comparisons and still requires its own validation.

- Deployment includes the live comparisons through `efdbdd7b8` and the scoped provider through `350408d1f`. [Concurrent recovery](https://github.com/auenkr/temporal-rs/actions/runs/52573430280) abandoned a task without killing the process. [Provider startup](https://github.com/auenkr/temporal-rs/actions/runs/52576854813) used the exact evaluation namespace. The provider and restore selectors must remain isolated.
- Scanner registration through `641b0c37f` preserves per-host SQL identity. [Ownership checks](https://github.com/auenkr/temporal-rs/actions/runs/52571834121) used one Rust process. Execution startup checks in 52569909759 passed before a formatting failure. Only formatting ran in 52571100284.
- Restore through `0d077340d` includes [competing Workers](https://github.com/auenkr/temporal-rs/actions/runs/52574111814) and [registration checks](https://github.com/auenkr/temporal-rs/actions/runs/52576687350). Keep the parent check followed by queue validation with both migration and restore enablement before polling.
- Nexus includes the durable inbound baseline through `e6d4c0a7a` and the deadline and TLS work through `f70a4a128`. [Successor comparisons](https://github.com/auenkr/temporal-rs/actions/runs/52575117641) exercised outbound HTTPS and inbound HTTP.
- Buffered replication through `a1ec7cbff` includes [sender restart](https://github.com/auenkr/temporal-rs/actions/runs/52575352037). The base also handles delayed completion. Keep one locked load, validate initial buffered ancestry separately, and route buffered failure before general losing-branch retention. The focused run did not establish task cleanup or crash safety during a write.

No default service activation or automatic scenario dispatch was added. The dedicated manual comparisons remain separate from the full CI matrix.
