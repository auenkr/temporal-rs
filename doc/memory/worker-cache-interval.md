# Scoped namespace cache refresh interval

On base `60f94d5b4`, take `c52bb408e` and `9ac02f77a` together.
The default registry adds `GetNamespaceCacheRefreshInterval` only inside
the existing scoped deletion metadata branch. The local activity accepts
zero arguments and reads `system.namespaceCacheRefreshInterval` on each
invocation. No provider signature, startup guard or workflow registration
changed. No server, deletion or reclaim workflow was started.

[Actions 52483715546](https://github.com/auenkr/temporal-rs/actions/runs/52483715546)
passed at `9ac02f77afe671e0608db2228545f0da46ade74e`.
[Artifact 18127374772](https://github.com/auenkr/temporal-rs/actions/runs/52483715546/artifacts/18127374772)
retains the matching traces. The earlier run 52482613644 failed to compile
the Rust test's encoding assertion. The second pick uses stable byte indexing.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` dispatched the
reclaim local activity by name through the SDK test registry. Rust executed
the registered binding from a test workflow and checked the LocalActivity
marker, json/plain encoding and identical workflow completion payload.
Each side reused one registry while setting and removing overrides.
The traces compare the activity name and decimal nanoseconds from Go's
decoded duration and Rust's JSON bytes. Strings preserve full i64 precision.

Both returned 2000000000 by default, then 1, 0, -17, 3123456789,
9223372036854775807 and -9223372036854775808 under overrides and
2000000000 after removal. The worker-batch server check and both global
isolation tests passed. This verifies duration retrieval only. Timer
behavior, visibility counts and stock temporal-system activation remain
outside this evidence.
