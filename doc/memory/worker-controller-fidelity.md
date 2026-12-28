# Worker controller payloads and typed read errors

Branch `t3/worker-controller-fidelity` follows `289ebb4ed`. Pick `668eb71ee`
then `578724db8` together, keeping the target workflow branch selector.
Only evaluation fixtures and gates changed. Run 52322580242 caught a fixture
compile error. Server protobuf metadata and data use Bytes, fixed in the second pick.

[Actions 52324024731](https://github.com/auenkr/temporal-rs/actions/runs/52324024731)
passed at `578724db8b97387fae108c56d27dc8dc3be89a30`, job 161825724059,
artifact 18060784908. Go was pinned to `6f1263af4e13f70502187053004d4680d582e043`.

Before and after Rust Worker restart (40129 to 40317), Go public version describe
and the injected Rust reader both asserted provider and scaler types and full
Payload equality against the same constants. Provider tag bytes were 01 02 03
and data ff 00 80. The scaler reversed these values. The Rust check runs before
the activity discards compute details and returns queues.

The synthetic controller query failure produced Go QueryFailed. For
IsVersionMissingTaskQueues the runner called pinned describeVersionFailedPrecondition
with that error and the failing next version. Go SDK failure conversion supplied
the expected application type, message and non-retryable bit. All three matched
Rust activity history for direct QueryFailed and wrapped FailedPrecondition in
both phases. Attempts were capped at one. This checks conversion and wrapping,
without running a second Go Worker or testing retry timing.

All 13 ordinary reads, four expected failures, four mock starts and four component
tests passed alongside Clippy and formatting. The excluded namespace retained
10 then 21 untouched histories and zero pollers. No live provisioning, controller
updates, default startup changes or production fixes were needed.
