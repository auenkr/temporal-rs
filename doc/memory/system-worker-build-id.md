# Build ID scavenger dry run

Branch `wip/m5-build-id-dry-run` after `ec705f08f`. The server has **5/7 guarded scanner implementations plus 1/7 read-only proposal binding**. Executions remains injected-only. Counting registrations gives six scoped paths, with no claim of six complete Go scavengers. The build ID binding cannot update Matching. It logs a namespace ID, task queue, observed user data version and ordered IDs. No automatic start was added.

The worker-batch global service requires `TEMPORAL_WORKER_BUILD_ID_DRY_RUN=1` and `worker.buildidscavengerenabled` (default false). It reuses the schedule scanner's isolated `evals-schedule-unknown` namespace, two disposable PostgreSQL names and loopback guard. It lists nondeleted metadata pages and restricts task queue reads to the configured active namespace. It decodes Go heartbeat page tokens and indices, applies retention and recent-default protection, counts versioned workflows through the existing visibility query helper, and never proposes a queue default or the default of a set that still has active members.

[Actions 52260527745](https://github.com/auenkr/temporal-rs/actions/runs/52260527745/job/161612989955) passed on `11ac3221b` with pinned Go `6f1263af4e13f70502187053004d4680d582e043`. [Artifact 18036685158](https://github.com/auenkr/temporal-rs/actions/runs/52260527745/artifacts/18036685158) contains both reports and formatted source. The notes commit retains the tested gofmt output. Go and Rust used real SQL metadata, task queue and visibility managers against the same disposable databases after enabling default read-only transactions. Go intercepted Matching with a mock. Rust captured proposals directly. No running services, live repairs or real compatibility updates were involved.

| Mode | Ordered visibility queries | Proposed IDs on queue b at version 17 |
| --- | ---: | --- |
| Normal | 5 | unused, former-default, old |
| Ignore retention | 6 | unused, former-default, young, old |
| Resume after a | 4 | unused, former-default, old |

All 15 query texts and counts and three proposal tuples matched. One-entry pages made the resume cursor observable. The used ID on queue a was checked in both full scans and skipped on resume. On b, a used ID protected its set default. A recently demoted ID stayed protected even with retention disabled. Rust also rejected corrupt heartbeat input and honored pre-cancellation without queries or proposals. Heartbeat presence was verified on both sides, not exact cadence or every intermediate token.

Fixture lessons from 52259558256 and 52260081957 are to use the case-sensitive Proto3 blob label and populate NamespaceDetail.ReplicationConfig even for a local namespace. Pinned Go dereferences the latter while reading metadata. Remaining gaps include multiple active namespaces, concurrent version changes, failure injection during scans, real worker polling and mutation behavior. Keep the mutation client absent from this dry run.
