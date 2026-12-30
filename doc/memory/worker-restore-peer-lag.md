# Force standby namespace cache lag during restore

Manual worker-restore-live.yml path `peer-lag` extends 2b896ec5b and keeps the paired peer-midtakeover controls. [Actions 52637870073](https://github.com/auenkr/temporal-rs/actions/runs/52637870073/job/162891984406) passed at f4195c86e with pinned Go 6f1263af4e13f70502187053004d4680d582e043. [Artifact 18196406335](https://github.com/auenkr/temporal-rs/actions/runs/52637870073/artifacts/18196406335) includes the runner patches, receiver logs, retry traces and raw activity snapshots.

The original SQL lock experiment 52635387659 blocked both arms before job submission. Operator RestoreNamespace waits for persistent convergence across clusters and returned Unavailable with standby config version 0 below 1. To exercise the later History check, the disposable Go registry patch holds only the existing evals-restore-target entry matching the marker UUID in the standby peers process. The fixture observes cached and persisted versions 0/0 then 0/1, verifies the standby Admin record has the same restore ID at version 1, and removes the marker after repeated failures and a fresh SQL heartbeat. Operator and History checks remain intact. The standby peers process includes History, Matching and the bootstrap Worker. Both arms use Go Frontends, disposable PostgreSQL, a parked Operator job and identical barriers. Rust uses explicit discovery, Go scoped registration.

Both Workers retried the first execution against standby while active had one successful refresh. At least two Worker failures preceded the heartbeat check. SQL retained schedule 5, attempt one, the original owner, zero of three processed, no page token and listing incomplete. After release, the same schedule and start time advanced to one of three with a 170-byte token. Final stats were three processed and zero skipped.

* Go restore 891fa888-76fd-4c95-9407-27883d089338 passed in 86.13 seconds.
* Rust restore 575862ca-63bf-41d3-81bb-a3e6515d64e5 passed in 85.35 seconds.

Each standby recorded 11 handler entries. Eight rejected the same run at version 0 below required 1, and each of three distinct tuples succeeded once. Active recorded exactly three entries and successes. The oracle reconciles ingress against observed rejections and exact success tuples. Eight is an observation, not a fixed retry budget. The check counts successful Admin calls and does not inspect individual regenerated tasks.

Both clusters converged to identical COMPLETED records at version 2. Three samples over ten seconds showed stable receiver counts, the original 18-event closed workflow and no SQL activity rows. No stock activation or runtime edits. Combined takeover under forced lag and late retries beyond this window remain untested.
