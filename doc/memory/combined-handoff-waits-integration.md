# Batch 14 integration evidence

The [batch 13 base](combined-chasm-owners-integration.md) was fast-forwarded to `43e1cda0cca9e757a0803adcff435bf22a29dcc6` after checking all eight comparisons, 20 archives and both drivers' checkout logs. Batch 14 is `wip/combined-43e1cda0c` at `6daab8ffb4bd5f86fafc8c099e736ecf5458eb20`, tree `3f1b2558724a6d237321b704bf9270352d6d5013`. The Go pin remains `6f1263af4e13f70502187053004d4680d582e043`.

## Integrated source ranges

* History `e784f01ef..83404b1c6`, replication `cf3aed6d..16cba4639`, Matching `484618523..bd95cd3bd`, Frontend `56ea8051f..8421f1465` and scheduler `52050a59d..531d8aee8`. Kept both Matching and scheduler manual choices in the shared Evals workflow.
* Worker startup `5e286546c..2f1db22c5` and scoped waits `94c8509f1..b7510f05b`. Using the common ancestor preserved the existing scanner implementation without importing scanner experiments.
* CHASM `f94a2cde0..1295d9ed6` retains the role comparison alongside the new cross-owner checks. Cassandra `9e8ed45b9..0ff4b1fe1` includes execution `a46ff8143` and reset `ca1f5795a` once. Visibility `7acf03424..df85a7cd1` keeps the original push branch. Archive `5d3fff253..a89f07623` adds fork preflight coverage.

[Initial preflight](https://github.com/auenkr/temporal-rs/actions/runs/53159483806) flagged a nested migration wait condition. The combined guard still rejects mismatched namespace or remote cluster for scoped waits. [Final preflight](https://github.com/auenkr/temporal-rs/actions/runs/53160318843) at driver `916dd7c06` reproduced the candidate tree and passed strict workspace and four Worker feature Clippy checks, formatting, Go vet and tests, RPC and role inventory and both CHASM evidence checks.

## Focused Actions

[Live CHASM](https://github.com/auenkr/temporal-rs/actions/runs/53161146207) recorded 44 method rows, 69 same-owner calls per implementation and 42 cross-owner calls in each direction. [Nexus policy](https://github.com/auenkr/temporal-rs/actions/runs/53161149211) and [LOW resend](https://github.com/auenkr/temporal-rs/actions/runs/53161152618) passed. Resend sampled the 2 to 4 shard sender-first Rust cross-swap with four waves.

[Standard Worker](https://github.com/auenkr/temporal-rs/actions/runs/53161155772) passed the namespace turnover and isolation checks. [Cassandra](https://github.com/auenkr/temporal-rs/actions/runs/53161158878) passed shard, execution, reset and queue comparisons with shards enabled.

[Matching](https://github.com/auenkr/temporal-rs/actions/runs/53161138195) passed the signed expiry comparison and live arrivals across graceful owner replacements. [Scheduler](https://github.com/auenkr/temporal-rs/actions/runs/53161141653) passed both retry exhaustion paths with Rust History and Go peers, including Rust-authored continuation. [Elasticsearch](https://github.com/auenkr/temporal-rs/actions/runs/53161162106) passed the disposable visibility and TLS checks.

[Isolated driver](https://github.com/auenkr/temporal-rs/actions/runs/53161134693) at `f3b8bee07` passed all five jobs. It used the candidate S3 fork fixture, native wait progress from `d41ab9b4b`, heartbeat transport from `5204f2e93` and Frontend interruption controls from `e7eba8131` on PostgreSQL and MySQL. Those revisions supplied job definitions only. The two listener jobs each required eight interrupted workflow outcomes with one durable row. The fixtures cover controlled response loss and sequential ownership. They do not exercise concurrent owners, real cloud endpoints or unrestricted Worker startup.

## Full matrix and artifact provenance

[CI](https://github.com/auenkr/temporal-rs/actions/runs/53161134753) passed on attempt one. Workspace checks, both builds, baseline and seven Rust combinations succeeded. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53161134753/job/164633043295) reported 23 sets of 22 passing scenarios.

All 22 archives were nonempty and unexpired at inspection. Ten CI and seven focused outputs match the candidate directly. Two preflight archives belong to the preflight driver and three isolated outputs to the focused driver. The checkout logs for preflight jobs 164619177215 and 164619177490 and isolated jobs 164621724917, 164621725071, 164621725109, 164621725143 and 164621725225 all recorded the full candidate SHA. The format archive contains the clean-tree patch. Evidence is committed separately from the tested source.
