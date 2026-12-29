# Nexus validation with PostgreSQL

[Actions 52481242852](https://github.com/auenkr/temporal-rs/actions/runs/52481242852)
passed at `abb25d3e48c4aa7d2cbdff7c0bde791f84313fed` on base `8692b3a29`.
[Artifact 18126389893](https://github.com/auenkr/temporal-rs/actions/runs/52481242852/artifacts/18126389893)
contains the fixture SQL, three database snapshots, both traces and the
runner formatting patch applied before compilation and kept in the follow-up.

The scoped server already passes its Nexus manager to the list-only
`EndpointPages` binding described in [worker-nexus-validation.md](worker-nexus-validation.md).
No runtime pick or signature change is needed over that base. The new
probe uses the same manager implementation through a recording wrapper.
Go `6f1263af4e13f70502187053004d4680d582e043` dispatches the registered
activity by name in the SDK test environment. Rust checks the local marker
and terminal command in a test workflow. The existing synthetic Rust
registration test also passed after extracting the shared probe.

The eight traces were byte-identical across 15 list calls per implementation.
They include input and output tokens, ordered IDs, row versions, names,
page sizes, table versions and application failure details.

| Target | Page size | Calls | Outcome |
|---|---|---|---|
| Empty database | 2 | 1 | Success, table version 0 |
| tenant-2 | 2 | 1 | Non-retryable FailedPrecondition naming endpoint-2 despite a continuation token |
| tenant-4 | 1, 2, 3 | 4, 2, 2 | Same failure naming endpoint-4 |
| Missing | 2, 3 | 3, 2 | Success after an empty or short final page |
| tenant-4 with bypass | 1 | 0 | Success |

Setup inserted four protobuf rows out of order, including an inert external
target. All populated database responses reported version 17. Both clients
kept the requested version at zero. PostgreSQL 17.5 used read-only database
defaults and a role granted SELECT on just the two Nexus tables. The job
checked write privileges and compared ordered endpoint bytes and partition
status before reads, after Go and after Rust. All snapshots matched.

This covers stable SQL fixtures and registered local execution. Concurrent
changes, live worker polling, stock startup and the deletion workflow remain
outside the comparison. No namespace guard or mutation path changed.
