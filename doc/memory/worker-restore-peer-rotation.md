# Rotate a standby during a checkpointed restore

Manual worker-restore-live.yml path `peer-rotation` builds on 2c6eac9f6. [Actions 52616363844](https://github.com/auenkr/temporal-rs/actions/runs/52616363844/job/162819313387) passed at 7400c27ac with pinned Go 6f1263af4e13f70502187053004d4680d582e043. [Artifact 18183354724](https://github.com/auenkr/temporal-rs/actions/runs/52616363844/artifacts/18183354724) retains per-arm logs, SQL activity snapshots and disposable instrumentation. The branch trigger was removed after testing.

Each arm uses fresh PostgreSQL stores, Go Frontends and a parked Operator job. Go uses scoped registration. Rust uses normal startup with explicit target, replica discovery and per-host placement. No stock guard or runtime change.

At the first durable page boundary, Operator rejected removing the referenced standby with FailedPrecondition naming the target. UpdateNamespace then removed and restored the standby. Both Admin records showed one then two replicas with the same running restore and namespace UUID. The fixture retired a loopback relay and its established connections before releasing page two. Both Workers retried the same standby run at least twice. A fresh SQL heartbeat retained schedule 5, attempt one, owner, start time, one of three processed and the exact 170-byte token. Only active had received the second execution.

Operator changed the standby address to 127.0.0.1:8233 during retries. Both Workers completed without restarting either Frontend or retrying the activity. Both Admin records completed and each receiver logged exactly the three expected namespace, workflow, run and restore version tuples.

* Go restore 5a96b497-2895-4948-a206-7be6d58f34c2 retired port 37345, standby PID 19136, 78.51 seconds.
* Rust restore 91f8bcc8-855e-4c42-be59-29e66cbbba22 retired port 44091, standby PID 20261, 77.79 seconds.

Membership changed while listing was paused. This proves persisted removal and readdition on both clusters. It leaves routing while excluded, permanent peer deletion, concurrent remotes and rotation during an outstanding successful RPC untested. Rotation changed the address of the same standby.
