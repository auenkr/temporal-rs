# Bounded SDK soak on all-Go and all-Rust services

Apply `9efffc7d5` and its manual-only cleanup together on `860c0050d`.
Temporal bounded SDK soak is a separate manual workflow. It used one
temporary branch push for [run 52465666683](https://github.com/auenkr/temporal-rs/actions/runs/52465666683/job/162304927259)
at `9efffc7d588be96b2df06cfb3404ee5d148f2b1e`.
[Artifact 18121178152](https://github.com/auenkr/temporal-rs/actions/runs/52465666683/artifacts/18121178152)
has digest `sha256:6fe1f7b73a93822698191c32778d1f6a59dbe5e4e1dd1171c3aca0aea6643bf4`.

The same public Go SDK v1.51.0 application ran sequentially against
Go `6f1263af4e13f70502187053004d4680d582e043` and Rust with worker-batch.
Each used fresh PostgreSQL databases and a unique namespace. Each arm
scheduled 120 roots at one-second offsets from a monotonic origin,
independent of prior completions. Each root queried, signaled, slept,
retried an activity, completed a child and continued as new.

| Arm | Closed runs | Peak open initial roots | Max launch lag | Final paired zero samples in ms from origin |
| --- | ---: | ---: | ---: | --- |
| Go | 360 | 3 | 1 ms | 121137, 121641, 122144 |
| Rust | 360 | 3 | 1 ms | 121236, 121756, 122265 |

Join each arm's `soak/ledger.json` by ID to its `<id>.result` for all
three run IDs, then to each raw history and the paginated visibility
collection. The checker requires every slot within 500 ms, overlapping
initial roots by server timestamps, unique runs, correct event links,
results, visibility status and unchanged service identities. Both arms
matched on ordered application events and outcomes. All 720 runs closed
(480 completed and 240 continued as new). All 42 rejection controls passed.

After closure, `soak/drain.json` records elapsed milliseconds and public
DescribeTaskQueue approximate backlog counts for workflow and activity
tasks on sdk-canary. Three consecutive zero pairs at least 500 ms apart
are required. This measures reported end-state backlog only. It cannot
establish partition-level emptiness, peak queue depth, sustained capacity,
long-term stability or fault recovery. Launch lag measures client dispatch.
The original three-root modes remain the default and were not rerun.
