# Rejoin a standby before the last restore page

Manual worker-restore-live.yml path `peer-midjoin` extends f2c3aa03c. [Actions 52626403770](https://github.com/auenkr/temporal-rs/actions/runs/52626403770/job/162853510283) passed at ce778a047 against pinned Go 6f1263af4e13f70502187053004d4680d582e043. [Artifact 18190351714](https://github.com/auenkr/temporal-rs/actions/runs/52626403770/artifacts/18190351714) contains receiver logs, raw SQL activity snapshots, barrier tokens and the excluded execution tuple.

The disposable fixture uses two page barriers. After the first refresh reached both Frontends, the test removed standby from the namespace and waited for a fresh SQL heartbeat at one of three. The second page ran with only active in scope. After its distinct continuation token matched SQL at two of three, UpdateNamespace restored standby. Both Admin records showed the same running restore at version 3 with two replicas. A fresh SQL heartbeat preserved the second checkpoint before release of the last page. Both checkpoints retained schedule 5, original owner, start time and attempt one.

* Go restore 7b80c409-6e94-46fc-aaee-6e9e4f9af7b9 used two different 170-byte tokens and passed in 167.74 seconds.
* Rust restore 0d61d149-70d9-4418-8291-7d110a8aac69 used 170- and 169-byte tokens and passed in 167.53 seconds. Tokens are opaque and checked against each arm's own page boundary.

Both arms processed three with zero skipped. Active received all three once. Standby received transport-2 before exclusion and transport-0 after rejoin, with no backfill of transport-1. The fixture derives the excluded tuple from the active log and compares exact handler ingress and success multisets independently. Both replicas converged to identical COMPLETED records at version 4 including close time. Three samples over ten seconds showed unchanged request counts, the same closed 18-event workflow and zero SQL activity rows.

Go uses scoped registration and Rust uses normal startup with explicit discovery. Go Frontends and PostgreSQL are disposable, the original Operator job stays parked, and stock guards are unchanged. This covers settled changes between pages. It does not cover membership changes during an outstanding RPC, cold recovery or duplicates beyond the observation window. The final elapsed logs measure checks after completion, not time since rejoin.
