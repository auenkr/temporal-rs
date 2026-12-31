# Resuming filestore history across processes

The History archival cross-read workflow uses a separate run ID
`interrupted` inside its temporary ARCHIVE_DIR. Pinned Go 6f1263af4
writes six batches with lengths 2, 1, 3, 1, 2, 1. Page size is an event
target and readers return whole batches.

| Reader | Target | Event IDs | Next batch index |
| --- | ---: | --- | ---: |
| Go | 1 | 1–2 | 1 |
| Rust | 3 | 3–6 | 3 |
| Go | 2 | 7–9 | 5 |
| Go | 10 | 10 | terminal |

Go saves the first cursor and independently computes the expected second
cursor. Rust resumes from disk, checks the exact middle batches and cursor
bytes, and rewrites the archive. A fresh Go process uses Rust's cursor on
that copy and compares the final batches with the original. The ordered
one-shot IDs must be exactly 1 through 10. This simulates interruption at
completed page boundaries, without testing a crash during publication.

[Run 53036122280](https://github.com/auenkr/temporal-rs/actions/runs/53036122280)
passed at d8d5cbca2, including `interrupted_history_read` and Go readback.
No skipped or repeated events were observed. No reader change was needed.
