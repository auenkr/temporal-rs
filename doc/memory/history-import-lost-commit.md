# Import: lose only the successful commit reply

The existing dual-loss fixture loses the append reply too and expects six
physical rows. The acknowledged successor fixture never loses the commit.
`LOST_IMPORT_COMMIT=true` isolates commit loss after an acknowledged append,
with four physical rows. Take `4a229c462` then `f7c97d275` on the successor
fixture. The focused workflow accepts `lost_commit`; its default manual
mode remains acknowledged successor commit. Main workflow gates unchanged.

[Run 52194270465](https://github.com/auenkr/temporal-rs/actions/runs/52194270465)
passed 3/3 at `f7c97d27509338805b30a8743e17ea8a9173b9ca`, Go pin
`6f1263af4e13f70502187053004d4680d582e043`. Only History changes.

| Stage → append/commit | Job | Replay PIDs (cold, warm, cold) | Artifact |
|---|---|---|---|
| Go → Go | 161400938835 | 27463, 27463, 27636 | 18008394627 |
| Go → Rust | 161400939240 | 27590, 27590, 27762 | 18009508983 |
| Rust → Go | 161400939223 | 27920, 27920, 28071 | 18010101592 |

The relay saw upstream OK and PostgreSQL `1|4` before shutdown. The caller
got Unavailable with no response and the original token. After killing the
committer, replay twice on the original implementation, then kill it and
replay on a fresh committer. All nine duplicate requests returned nil and
AlreadyExists (`duplicate task, completing it`), not OK. Execution data and
state hashes, current ownership, record version 2, next ID 6, version 1 and
ordered physical node digest stayed unchanged. Each final cold read returned
the four source blobs exactly once at `[1 3 4 5]`. This is sequential explicit
replay with gRPC retries disabled, not a concurrent or automatic retry test.
No runtime change or strict credit.

On M2, set `lost_commit` in the manual History import successor commit workflow. Leaving it off keeps the original two cross-language successor cases. The run above covers the source branch only.
