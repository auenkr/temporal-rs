# Live Worker replacement during a signal batch

Base `46db3c4d0`. The existing CLI comparison restarts Rust with Rust;
this isolated test replaces only Worker in both directions. All other
processes remain pinned Go at `6f1263af4e13f70502187053004d4680d582e043`.
Actions builds a Go overlay limiting batch pages to two (normally 1000)
and recording list tokens in the disposable Frontend log. Rust uses its
existing two-item test setting. No production registration changes.

Use a fresh namespace and 15 unpolled targets per direction. Crash after
an attempt-one partial heartbeat. Read the checkpoint again while Worker is
down. Require the replacement's first namespace list token to match it,
the new process and consumer identities, attempt two, eight pages, exact
success totals and dual replay. Inspect every target run for exactly one
matching signal. This checks durable outcomes, not exactly-once transport:
in-flight work after the checkpoint may be retried with a stable request ID.
This does not test arbitrary operations or noncanonical heartbeat encodings.

Actions `52220827273`, job `161486124663`, passed at
`5c6c7f795e270fed4d7264ce524034961259a7e2`. Both Go→Rust and Rust→Go
reported `token=matched attempt=2 pages=8 targets=15 duplicate=0 skipped=0`.
Each replacement resumed at the persisted cursor and completed attempt two.
Both replayers accepted the history. Each of the 15 target histories per
direction contained exactly one expected signal.

Heartbeats can lag accepted signals. The first Worker could have signaled
every target before crashing, with retries deduplicated. The observed
outcomes do not identify the first writer or prove that the replacement
delivered a previously unseen signal. See `worker-batch-swap-audit.md`.
