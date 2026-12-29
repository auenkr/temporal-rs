# Concurrent filestore reads at forced overwrite boundaries

The [post-publication service comparison](sdk-history-postarchive.md) left
a question about reads during replacement. Its strict byte check failed
in all four arms. The retained comparison found equal JSON values only
at the snapshots. This separate experiment uses no services or databases.

## Method

The [manual workflow](../../.github/workflows/filestore-overwrite.yml)
compiles the [Go probe](../../evals/filestore-overwrite/probe.go.txt) and
[Rust probe](../../rust/evals/filestore-overwrite/probe.rs) in a disposable
runner checkout. The [driver](../../evals/filestore-overwrite/compare.py)
inserts barriers only at exact source matches. It seeds a fresh copy per
writer and record type using the existing Go fixture. Go rewrites the
original encoded bytes through filestore writeFile. Rust reads and
reserializes the same records through write_history and write_visibility.

Each writer signals a marker then blocks on stdin. The driver runs each
reader in a separate process, checks the writer is still alive and only
then releases it. Go pauses after removal and after creation before writing.
Rust pauses after syncing the staged file and after persist before directory
sync. Ordinary baseline and final reads bracket each pair. Success requires
all three history batches at explicit version 10 or the single visibility
record in namespace ns and no continuation. Go checks the projected
execution against the seed query. Rust checks the complete visibility record.

These are forced schedules. They cannot estimate the probability or
duration of a natural race. They do not simulate an interrupted write,
a partial nonempty file, a crash, a reader spanning the rename syscall,
or a different filesystem. The writer is publishing equivalent content,
so a successful read alone cannot identify the generation.

## Observed results

[Actions job 162535304614](https://github.com/auenkr/temporal-rs/actions/runs/52534253659/job/162535304614)
at `8689d7c77b682cd9e1c6cf9d2f94b7d3a44e05b2` passed all 32 expected
outcomes. [Seven-day log artifact 18149138154](https://github.com/auenkr/temporal-rs/actions/runs/52534253659/artifacts/18149138154)
has SHA-256 `5d1cd5c58d6c48b82657d80ad6dbb928c7a9cdd1a80c0aa1ab24b2744acee3e7`.

Go and Rust readers agreed at every boundary. All 16 baseline and final
checks returned the expected content. The other 16 checks observed these
results with the writer blocked.

| Writer and pause | History, both readers | Visibility, both readers |
| --- | --- | --- |
| Go after removal | NotFound | Success, zero records and no cursor |
| Go after creation | Internal | Internal |
| Rust before persist | Complete | Complete |
| Rust after persist | Complete | Complete |

Go logged EOF for empty history and a protobuf JSON syntax error for empty
visibility. The removal gap is especially important for consumers doing a
census. Retrying errors alone misses the successful empty response. For a
completeness check, reconcile expected IDs after publication settles.
Preserve Rust's staged replacement. Keep this manual characterization
separate from an uninterrupted availability gate because it deliberately
expects the Go gaps. The earlier strict byte failure remains open.

On `a220d6f24` take `a6d6adc1c` and this note. Skip the temporary branch
trigger and restoration. No runtime files changed in the repository.
