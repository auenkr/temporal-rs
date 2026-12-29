# Completed SDK workflows after filestore retention

[Run 52512839799, job 162462645153](https://github.com/auenkr/temporal-rs/actions/runs/52512839799/job/162462645153)
passed at `a3e80be73941258d9f2760fb7168349b60390d26`.
[Artifact 18141244221](https://github.com/auenkr/temporal-rs/actions/runs/52512839799/artifacts/18141244221)
is temporal-sdk-archive with seven-day retention and SHA-256
`1175cda2e6548592b13ff3239078fcedb90270785c4c6e3c38f81ae41da91ee1`.
On coverage base `91ec31a0e` pick `c4ad8c56b` and this note. Skip
the push trigger and removal. The manual workflow is
`.github/workflows/temporal-sdk-archive.yml`.

This covers the archival.history and archival.visibility gaps in the
[Cadence case inventory](cadence-canary-coverage.md) for Temporal filestore.
The earlier frontend_archive scenario uses terminated executions and
archival-restart exercises a publication fault. Here the same Go SDK
v1.51.0 application completed archive-target and archive-control normally
in each fresh namespace. The launcher checked process commands, paths
and PIDs. Go was pinned to 6f1263af4e13f70502187053004d4680d582e043.

| Arm | Frontend | History | Equal archived histories | Filtered archive records | Rejected mutations |
|---|---|---|---:|---:|---:|
| gggg | Go | Go | 2 | 2 | 4 |
| rggg | Rust | Go | 2 | 2 | 4 |
| grgg | Go | Rust | 2 | 2 | 4 |
| rrgg | Rust | Rust | 2 | 2 | 4 |

Each arm used separate PostgreSQL 17.5 databases and separate history
and visibility file URIs under a temporary Actions runner directory.
Namespace retention was 20 seconds with the existing frontend-archive
polling configuration. Both runs appeared completed in live visibility.
Describe and SkipArchival reads then returned NotFound and the live
count reached zero. After shutdown SQL found zero matching rows in
executions, current_executions and executions_visibility.

Every archived history page indicated archived=true. The assembled five
events matched the live protobuf history, including the SDK result.
Each workflow ID, run ID, type and completed-status query returned only
the corresponding record with the correct memo and history length.
Following the cursor returned an empty terminal page. Crossed run IDs
and terminated status returned nothing. Running status was rejected.
Per-arm mutations removed an event, exchanged visibility records,
restored a live count or changed a process ID. All were rejected.

Matching and the system Worker stayed Go. This evidence covers short
completed workflows on local filestore only. It does not cover cloud
providers, cross-host durability, crash recovery or other backends.
No runtime activation or batch-accounting changes are included.
