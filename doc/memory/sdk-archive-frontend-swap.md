# Frontend replacement after primary deletion

[Job 162480900281](https://github.com/auenkr/temporal-rs/actions/runs/52518267516/job/162480900281)
passed at `0003d5e5825bccc45881c1dfa377eb322b4e3bbb`.
[Artifact 18143946725](https://github.com/auenkr/temporal-rs/actions/runs/52518267516/artifacts/18143946725)
is temporal-sdk-archive-swap, retained for seven days with SHA-256
`9701bdd0d082ab078584d5ba2fc9ffb9e3451444ec4282557eddbd16a54ecd79`.

On [static coverage](sdk-archive-canary.md) through `5177fc776`, take
`9e9140050` and `a587c402` together plus this note. Skip temporary
triggers and removals. The manual temporal-sdk-archive workflow defaults
to static mode. Select replace_frontend for the two-reader comparison.

| Initial arm | History | Frontend | Verified PIDs |
|---|---|---|---|
| gggg | Go | Go → Rust | 24109 → 24506 |
| rggg | Go | Rust → Go | 24631 → 25030 |
| grgg | Rust | Go → Rust | 25158 → 25559 |
| rrgg | Rust | Rust → Go | 25682 → 26083 |

The original reader verified both completed workflows against their live
histories after retention. The application stopped polling and closed its
client. Before stopping Frontend, the launcher checked zero matching rows
in executions, current_executions and executions_visibility. History,
Matching and system Worker retained their PIDs and binaries. Matching and
Worker stayed Go. After graceful replacement the SDK waited for the
namespace-specific readiness marker and opened a fresh connection.

Both readers checked the same two file URIs, primary NotFound responses,
zero live visibility, archived flags and complete five-event histories.
Each exact archived visibility query returned the same execution record
and an empty terminal continuation. Wrong status and crossed IDs returned
no records. Running was rejected. All nine mutations per arm were rejected,
including a reused Frontend, remaining primary row, changed URI and altered
second-reader history or visibility. SQL was checked again after shutdown.

[Initial job 162470644607](https://github.com/auenkr/temporal-rs/actions/runs/52515229319/job/162470644607)
failed because the SDK fixture reused its closed connection. The correction
restored the readiness wait and redial without changing acceptance checks.
Only the corrected run establishes two-reader coverage. This tests fresh
queries on disposable local filestore. It does not transfer a cursor
between readers, replace History, or exercise external storage.
