# Public SDK long history pagination

On `cfb767fc3` take `996ffc13f` and its manual-only cleanup together.
The existing soak paged visibility. The forward History and handoff
scenarios used internal clients on short histories. This separate manual
workflow exercises public forward history on a closed, continued run.

[Actions 52469548891](https://github.com/auenkr/temporal-rs/actions/runs/52469548891/job/162317630588)
passed on `996ffc13f57cb8dbee5967c1c02c437fab77fde7` using a temporary
branch push trigger. [Artifact 18123427416](https://github.com/auenkr/temporal-rs/actions/runs/52469548891/artifacts/18123427416)
has digest `sha256:f60708e4811ca8cd5592797c79d71007908a43e5080b12773d1d73019621d98d`.

The same Go SDK v1.51.0 binary ran against pinned Go
`6f1263af4e13f70502187053004d4680d582e043` and Rust with worker-batch.
Each arm extended canary-01 with 64 sequential 100 ms workflow timers
before the usual timer, retry, child and continue-as-new. The other two
roots retained the short path. The extended root had a 180 second timeout.

| Arm | Initial run | Successor | Events | Pages at 3 | Pages at 17 |
| --- | --- | --- | ---: | ---: | ---: |
| Go | 01a2c09f-d648-76f9-aaf2-0aab1edc520f | b8de123a-2f4d-4b09-a19d-9af330e73f15 | 349 | 71 | 13 |
| Rust | 18201a04-4f2a-498c-8254-4d51b69c8125 | c9cce745-b129-439e-8932-eedbc6fdb174 | 349 | 71 | 13 |

Each arm retains request and response pairs in `history-pages/{3,17}.json`.
MaximumPageSize is a request hint. Whole event batches may exceed it.
The checker follows opaque tokens through exhaustion, rejects cycles,
checks every ID in order, verifies timer and continuation links and
compares each concatenated traversal to the SDK iterator for that run.
Application events and results matched across arms. With writers stopped,
the read-only checker matched every decoded PostgreSQL event to the SDK
history for all 18 runs, plus 18 executions, 12 current and 18 visibility
rows. All 64 public and 30 SQL rejection controls passed, including
missing, duplicate, reversed and altered events, wrong runs, broken
cursors and incorrect successor IDs.

This covers two explicit page sizes per closed predecessor on stable
services. Open-run paging, cross-server cursor transfer, archival and
multi-branch histories remain outside this comparison. Separate soak
and live suites were not rerun.
