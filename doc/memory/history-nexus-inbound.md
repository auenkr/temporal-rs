# Inbound Nexus callbacks after History replacement

[Actions 52561912506](https://github.com/auenkr/temporal-rs/actions/runs/52561912506) passed on 3a96cee12, job 162631061813, artifact 18160919171. The pinned Go revision was 6f1263af4e13f70502187053004d4680d582e043. Apply e5e5d24c5 after [external delivery](history-nexus-external.md) at b116095ed. Skip the branch trigger and restoration. The manual caller is history-nexus-inbound.yml. This change adds comparison coverage only.

Each pair created three independent external operations before replacing History. The disposable loopback receivers checked the callback URL against the expected namespace-scoped Go Frontend route and captured the original tokens. The test decoded the source namespace, business ID and run. It kept the Frontend alive and required a new History PID before posting callbacks. No callback token was logged.

| History owners | History PIDs | Go Frontend PID | Outcomes verified |
| --- | --- | --- | --- |
| Go → Go | 26089 → 26191 | 25961 | succeeded, failed, canceled |
| Rust → Go | 26695 → 26799 | 26545 | succeeded, failed, canceled |
| Rust → Rust | 27051 → 27154 | 26545 | succeeded, failed, canceled |
| Go → Rust | 27413 → 27501 | 26545 | succeeded, failed, canceled |

All 12 operations returned HTTP 400 for the wrong namespace and malformed token, HTTP 200 for the original scoped callback, and HTTP 400 for both same-route and unscoped duplicates. Each accepted request advanced the database version from 3 to 4 and transition count from 2 to 3. The test compared the execution, current pointer and CHASM node snapshot after each rejection and checked siblings after each sequence. Each receiver saw exactly one start. Both explicit-run and current-run Describe calls matched expected protobuf outcomes on the live successor and a fresh Go History process. Cancellation came from the callback state without cancellation info on the wire.

This covers standalone external operations on disposable PostgreSQL with Go Frontend, Matching and system Worker. The callback client disables redirects and uses loopback HTTP. It does not establish Rust Frontend behavior, TLS, remote authorization, first acceptance on the unscoped route, response-body parity, concurrent duplicate handling or a callback in flight during replacement. The separate external delivery scenario retains the explicit cancellation request and acknowledgment checks.
