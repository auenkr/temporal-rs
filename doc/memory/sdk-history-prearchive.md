# History replacement before publication of completed SDK workflows

[Job 162514250108](https://github.com/auenkr/temporal-rs/actions/runs/52528105273/job/162514250108)
passed at `8fd2f111524aec4cc70ddfbb46ebdfd44010fdb2`.
[Artifact 18147549141](https://github.com/auenkr/temporal-rs/actions/runs/52528105273/artifacts/18147549141)
is temporal-sdk-prearchive, retained seven days with SHA-256
`8b62c1afcdefde2b733fc9e8be3752fded0427319594515de605833e622fb293`.
On `ab29548f9` pick `d7260bb22` and `2bc26b7db` together plus this note.
Skip temporary triggers and removals. Select only replace_history in
the manual SDK archive workflow. Frontend replacement modes are separate.

The [earlier restart fixture](history-archival-filters.md) killed History
after publication for terminated workflows. The SDK reader swaps kept
History fixed. Here the original History closed two SDK workflows and
persisted both archival tasks before the opposite implementation published
their archives. The archive delay uses jitter, so elapsed time alone
cannot establish publication ownership.

| Initial arm | Fixed Frontend | History | Verified PIDs |
|---|---|---|---|
| gggg | Go | Go → Rust | 22129 → 22305 |
| rggg | Rust | Go → Rust | 23065 → 23222 |
| grgg | Go | Rust → Go | 23976 → 24136 |
| rrgg | Rust | Rust → Go | 24886 → 25050 |

After namespace registration the fixture put empty regular files at both
runner-local archive directory paths. The SDK completed both runs, saved
their live histories and verified closed visibility. The launcher checked
SIGKILL and reaped the original History. With History down, read-only SQL
matched both workflow/run pairs to executions, current executions and
category 5 scheduled tasks containing the workflow and run IDs. Both
visibility rows were closed within the 60-second retention window.
The SDK verified both placeholders remained empty regular files and
removed them before the launcher started replacement History.

Each arm produced two history and two visibility files. After deletion
each five-event archived history equaled the live protobuf history.
Both filtered visibility records matched the run, memo, status and
history length. Final SQL found no matching execution, current or
visibility rows. Seven rejection checks per arm passed. Frontend,
Matching and Worker processes stayed fixed, with Go Matching and Worker.

[Initial job 162510064973](https://github.com/auenkr/temporal-rs/actions/runs/52526875498/job/162510064973)
failed before replacement because PostgreSQL rejected space-padded
CHAR(64) run IDs in the visibility query. Trimming padding before the
UUID cast retained exact ID comparisons. No service changes.

This covers recovery of queued work on local filestore. It does not
require an attempted write by the first process or establish behavior
for partially written files, external storage or cross-host recovery.
