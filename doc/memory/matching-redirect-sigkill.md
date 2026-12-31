# First child poll after a Matching process crash

[Focused Evals 52952815708](https://github.com/auenkr/temporal-rs/actions/runs/52952815708) passed at 47d266d40 with Go 6f1263af4e13f70502187053004d4680d582e043. Use build_forward, auto services and one iteration. The original graceful and [explicit eviction checks](matching-cold-redirect.md) still run. A second series uses independent queues with no eviction.

The original owner stores one workflow task under the winning assignment build on root. With child 1 loaded, it installs winner → bridge → terminal and replaces terminal with canary at user-data version 5. The fixture kills Matching with SIGKILL and waits for exit. It checks the workflow's single source-build row before the kill, offline and after process replacement. The SQL version, encoding, bytes and build-ID index must remain unchanged offline. Startup verifies a new PID and the requested executable.

On the replacement, DescribeTaskQueuePartition with OnlyIfLoaded returns FailedPrecondition and “partition was not loaded” for child 1. The next request for that queue is a direct canary poll on child 1. There is no user-data warmup or fallback poll. After completion the loaded child's full protobuf must equal the decoded PostgreSQL data, the SQL snapshot must remain unchanged and the public rules and token must match the prior owner.

Three Go → Go controls and Rust → Rust, Rust → Go and Go → Rust each recovered the expected workflow and run on attempt one. All six cold reads matched version 5. No runtime difference surfaced. This covers a committed replacement and one pending redirected workflow per crash on PostgreSQL. It does not test an interrupted redirect transaction or overlapping owners.
