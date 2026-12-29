# Basic SDK signal, structured echo and query coverage

The original Cadence comparison left three signal routes untested. One public SDK parent and child exercise all three while checking a structured echo and two query states. The other partial probes for full sanity fan-out, a sliding activity window, terminal timeout handling, cancellation sources and parallel retries remain separate.

[Actions 52519081839, job 162483635612](https://github.com/auenkr/temporal-rs/actions/runs/52519081839/job/162483635612) passed at `f5ce0943ddbec95bbf56cf0de26e5fc2fc8bc663` on base `64f92e99f`. The [manual workflow](../../.github/workflows/temporal-sdk-signal-chain.yml) checks official Go SDK v1.51.0, pinned Go server `6f1263af4e13f70502187053004d4680d582e043`, stable service manifests and fresh PostgreSQL 17.5 databases.

| Stack | Parent run | Child run | Parent / child events |
| --- | --- | --- | --- |
| Go | 01a2c1c5-27de-771f-a342-926dfb5fabcf | 01a2c1c5-2841-7bf3-97d2-d4a0898b56d9 | 41 / 14 |
| Rust | 59f656b3-b9c0-4c04-aebc-98571112e570 | 79648839-2589-43df-8d4f-b0ca7a3c2fce | 38 / 14 |

The client queried the same parent run at `ready` and `round-trip-complete`, releasing each phase with a signal. The activity signaled its own workflow using the exact run ID and returned the same packet. The parent sent it through the child handle. The child signaled its parent by explicit workflow and run IDs and returned the packet. Checks include signal order and counts, sender identity for workflow signals, initiated event links, acknowledgments, child completion, both SDK replays and closed visibility. Payload values include integer 9007199254740993, a float, populated and nil pointers, a string slice, Unicode and a map. Both stacks returned identical typed values and phase summaries.

The first run 52517847398 rejected both stacks because the fixture expected an explicit target run ID for the child handle. SDK child targeting sets ChildWorkflowOnly and leaves that run ID empty. Pinned Go's transfer executor copies the initiated target into the acknowledgment. The corrected assertions require this exact distinction and still bind both actual runs through received signal and parent-child links.

SQL matched every public event within each arm plus both executions, current pointers and visibility rows. Mutating each of five received signal names in memory caused five rejections per arm. [Retained inspection 52520755339](https://github.com/auenkr/temporal-rs/actions/runs/52520755339) verified the artifact digest and printed the event sequences. Go finished a workflow task between the activity signal and activity completion. Rust recorded activity completion before the signaled task started, saving one schedule/start/complete sequence in this sample. No workflow task failed or timed out. This timing difference is not a fixed event-count expectation.

[Artifact 18145010189](https://github.com/auenkr/temporal-rs/actions/runs/52519081839/artifacts/18145010189) has seven-day retention and SHA-256 `724fc42aae0549deeb4de45634b5e0789defafed0965be787155630e8919a43c`. Only the paired manual workflow remains. The [SDK fixture](../../evals/cmd/sdk-canary/signal_chain.go) uses one parent and one child per stack, no mixed owners, failure injection, cross-namespace delivery or duplicate request retries. No service changes were needed.
