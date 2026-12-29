# Concurrent scoped restore checkpoints

[Actions 52569584952, job 162657874499](https://github.com/auenkr/temporal-rs/actions/runs/52569584952/job/162657874499) passed on e09c686014b2a6a877efb2a9accb99870bdbcbba over 173d8c73c. The manual worker-restore-live.yml overlap option runs pinned Go 6f1263af4e13f70502187053004d4680d582e043 then Rust against separate disposable PostgreSQL databases. Go Frontend, Matching and History stayed fixed within each case. Artifact restore-live 18165104049 retains the activity protobufs, continuation tokens and logs under route-go and route-rust.

| Worker | Target at barrier | Second at barrier | Test duration |
| --- | --- | --- | --- |
| Go PID 31958 | 1 of 3, 170 bytes | 2 of 5, 169 bytes | 7.14 s |
| Rust PID 32229 | 1 of 3, 169 bytes | 2 of 5, 170 bytes | 7.40 s |

One scoped Worker handled both jobs. The namespaces shared workflow ID strings. Disposable visibility wrappers limited the first page to one or two entries and blocked each second read independently. One SQL statement saw both run IDs with attempt one and the expected Worker identity. Each heartbeat contained its own estimate, processed count, nonzero start time, incomplete listing and exact token supplied to the blocked read. Tokens differed within each pair. Their lengths are observations only.

Releasing the second job yielded five processed, zero skipped and a completed namespace record. Only its activity row disappeared. The first namespace remained running with the same restore record, config version and decoded heartbeat, including the token. Releasing it yielded three processed, zero skipped and no remaining activity rows. Results retained their own checkpoint start times and matched memos. Both sides rejected crossed restore IDs as NamespaceRestoreStopped. Rust also refused the excluded UUID. The excluded restore and all original system jobs stayed untouched until cleanup.

This is concurrent work with ordered release on one host. It does not cover a crash with two checkpoints, different hosts or a simultaneous close race. The separate routing option retains sequential controls. Stock startup and runtime code are unchanged. Integrate the cumulative delta over 173d8c73c to keep manual dispatch only.
