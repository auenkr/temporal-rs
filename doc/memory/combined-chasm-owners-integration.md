# Batch 13 integration evidence

Base `dc8a42733325e6028d2e5353bd2bfdbf21aa3041` was fast-forwarded after [batch 12 verification](combined-visibility-idle-integration.md). Batch 13 candidate `wip/combined-dc8a42733` is `43e1cda0cca9e757a0803adcff435bf22a29dcc6`, tree `a08efd7696b8cb2127bda3a51b117c41bc3bb867`. The evidence commit is separate. Go remains at `6f1263af4e13f70502187053004d4680d582e043`.

## Scope

Applied deltas from `52050a59d` through CHASM `f94a2cde0`, History `e784f01ef`, resend `cf3aed6d`, SQL `14c50f31a` and Frontend `56ea8051f`. Cassandra `9e8ed45b9` starts after shared SQL work at `2581db6ce`. For Worker startup `5e286546c`, watermark and scanner `cfcf45707`, Elasticsearch `7acf03424` and archival `5d3fff253`, compared touched paths against the batch 12 base to exclude prior changes. Kept manual controls and removed the temporary Elasticsearch branch trigger.

[First preflight](https://github.com/auenkr/temporal-rs/actions/runs/53152706422) exposed formatting drift, overlapping delay ranges and moved AdminService locations. Applied runner formatting, made bucket bounds disjoint, refreshed RPC and role rows and added a role comparison. Worker admission now records isolated batch scope in the standard build. Wider modes still require a feature and explicit scope.

[Final preflight](https://github.com/auenkr/temporal-rs/actions/runs/53153357222) used driver `f86feb7b6` with both checkouts pinned to the candidate. Formatting reproduced the exact tree. Workspace Clippy, four Worker feature combinations, Go vet and tests passed. Inventory matched roles, RPCs and recorded CHASM status sets. Inventory is a source index. Live verification follows separately.

## Integrated checks

[Focused driver](https://github.com/auenkr/temporal-rs/actions/runs/53154012176) at `81d978628` pins the candidate in every job. It reuses the CHASM and S3 jobs and scoped fixtures from `44b8f3a94`, `e5c7ea958` and `9fda2bc28`. Both PostgreSQL and MySQL passed sequential Frontend membership changes. Scanner cleanup and migration watermark handoff passed in isolated fixtures. The strict live CHASM artifact records 22 methods each for Go (PID 13722 to 13943) and Rust (14120 to 14362). All 14 standalone retry tests passed.

[Standard Worker](https://github.com/auenkr/temporal-rs/actions/runs/53154012593), [Cassandra shards](https://github.com/auenkr/temporal-rs/actions/runs/53154015978), [SQL rollback on both stores](https://github.com/auenkr/temporal-rs/actions/runs/53154023006), [Nexus rejections](https://github.com/auenkr/temporal-rs/actions/runs/53154026254) and [2 to 4 shard resend](https://github.com/auenkr/temporal-rs/actions/runs/53154029529) passed. The resend sample covers sender-first progress with three held sources and Rust on both sides. These checks do not establish unrestricted Worker admission, concurrent ownership, all shard permutations or general service parity.

[Elasticsearch](https://github.com/auenkr/temporal-rs/actions/runs/53154019025) passed on a disposable node. [Direct S3 restart](https://github.com/auenkr/temporal-rs/actions/runs/53154012176/job/164599418882) passed against the fixture. No real AWS endpoint or production deployment was exercised.

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53154122749) passed on attempt one. Workspace checks, both builds, Go baseline and seven Rust combinations succeeded. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53154122749/job/164615006469) recorded 23 reports of 22 scenarios passing each.

All 20 artifact archives were nonempty and unexpired at verification. Ten CI and four focused archives match the candidate directly. GitHub associates four additional outputs with the focused driver and two with preflight (including the format archive for a clean tree). Checkout logs confirmed the candidate for all six focused driver jobs and both preflight jobs.
