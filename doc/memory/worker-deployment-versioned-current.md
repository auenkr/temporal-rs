# Ramp replacement with a versioned current

[Focused Actions 52980715835](https://github.com/auenkr/temporal-rs/actions/runs/52980715835) passed at `6a97d707b1ea39d49468548cb318461299c2d606` above `f0d820c14`. Dispatch deployment-provider.yml with versioned_current=true and other defaults. [Artifact 18338075194](https://github.com/auenkr/temporal-rs/actions/runs/52980715835/artifacts/18338075194) contains the provider logs, original namespaces, eight histories and Rust replay output. Commit `ec629a155` applies the one-line gofmt patch generated before compilation. Go pin was 6f1263af4e13f70502187053004d4680d582e043.

The [scoped parent](../../rust/crates/temporal-worker/src/deployment/workflow/parent.rs) previously rejected versioned ramps when current was versioned. It now calls the existing IsVersionMissingTaskQueues activity before activating a different versioned ramp unless the caller explicitly ignores missing queues. As in pinned Go, compare the current build with the candidate. Comparing the outgoing ramp with its replacement would incorrectly require the replacement to cover old-only queues. The scoped registration and drainage requirements remain, capacity defaults to 100 and shared polling stays disabled.

The [takeover eval](../../evals/worker/testdata/deployment_demotion_test.go) promotes provider.current at revision 1, ramps provider.build to 25% at revision 2 and replaces it with provider.next at 50% at revision 3. Both queue checks returned false before activation. Both shared queues retained current routing and the new ramp. The parent preserved the current summary and rejected deletion of both active builds without changing state. Each direction recorded one demotion, three Matching writes and two propagation acknowledgements. All 26 outgoing queues reached Drained. A workflow pinned to current stayed running while the outgoing pinned count went from one to zero.

- Go → Rust → Go → Rust passed in 378.62 seconds. Rust owned replacement, Go observed Draining and Rust completed drainage.
- Rust → Go → Rust → Go passed in 378.34 seconds with the reverse ownership.
- Both replayers accepted the parent and three version histories per case. No failed workflow tasks were allowed.

## Timing limitation

[Initial run](https://github.com/auenkr/temporal-rs/actions/runs/52973896657) reached Drained but failed the strict history check. [Diagnostic run](https://github.com/auenkr/temporal-rs/actions/runs/52976277735) exposed a fixture error counting revision-zero registrations as promotion. The eval now checks two inactive registrations and one current promotion independently.

[Equal-size trace](https://github.com/auenkr/temporal-rs/actions/runs/52978544327) captured propagation-complete at event 10, UnhandledCommand at 13, another propagation-complete at 14 and successful continue-as-new at 18. Go History rejects closure with buffered events. The passing fixture adds 24 old-only queues to the two shared queues, exercising two outgoing batches at the default batch size 25 and separating acknowledgement timing. This does not fix the equal-size closure race. The zero-failure assertion remains strict. Negative missing-queue responses, explicit bypass and traffic distribution were outside this run.
