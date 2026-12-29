# Scoped parent-close relay with membership identity

[Actions 52539586640](https://github.com/auenkr/temporal-rs/actions/runs/52539586640/job/162553623138)
passed on `40278f8f5`. Base `a62945ef9` retains the [original relay](sdk-scoped-processor.md).
`dd696a0d2` incorporates scoped registration through `2c4de4e0e` and
membership identity `d3c545bff`. Where those already exist, take only
`bd0c386c9` for the SQL checker. The final workflow is manual only.

The job verified the pinned Go revision and archive digest of Go Worker
baseline 52530823545 artifact 18149605705. Both eleven-child outcome ledgers
matched their respective retained Go arms. Each arm replayed twelve
application histories and checked 24 open SQL snapshots plus final SQL.

| History swap | Pending temporal-system run | Completed scoped run | Rust PID |
|---|---|---|---|
| Go → Rust | e0695c69-d4ed-4771-a1f7-9ad7b2a4fefc | cb06e6fc-05fa-4b77-a139-ddd951b4ee96 | 25034 |
| Rust → Go | f9ef9ff4-d354-4176-946b-92f813a6d53e | 5e39c286-36d2-4999-9cba-2060b5556c0e | 25622 |

Public and SQL histories agreed. Both automatic signals stayed unconsumed
in temporal-system with only start, signal and workflow task scheduled.
The fixture copied each validated payload to a distinct evals-processor-UUID
namespace. Both scoped processors completed in 12 events with one activity
on attempt one targeting three children and excluding eight. Workflow
starts, completions and activity starts used `temporal-system@127.0.0.1:7239`.
Process and namespace evidence remain separate because the address is shared
by both implementations. No system poller was enabled. This supplemental
comparison does not prove automatic delivery or per-host allocation.

[Artifact 18152971275](https://github.com/auenkr/temporal-rs/actions/runs/52539586640/artifacts/18152971275)
has seven-day retention and SHA-256
`d8e2896282245ddf81e4a1573e61f2518fb0c09a40258c6740f102f008b9b02b`.
Keep the old PID-based checker paired with its historical evidence.
