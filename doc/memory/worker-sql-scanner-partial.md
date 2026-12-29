# Mixed scanner recovery after a committed batch

[Actions 52587792783](https://github.com/auenkr/temporal-rs/actions/runs/52587792783/job/162721102335)
passed both TestScannerPartial directions on f240e2c7f above 601321013.
Artifact 18172399496 contains the logs. The manual scanner-registration
workflow retains the [pre-commit controls](worker-sql-scanner-mixed.md).
Only the new cases ran here. No runtime settings or startup guards changed.

Go and Rust process groups of 16 tasks. The disposable PostgreSQL test
seeded 48 expired tasks followed by expired, live, expired. It locked IDs
900016 through 900047. Before SIGTERM a separate reader saw exactly
900016 through 900050 at range 7 while pg_blocking_pids identified the
waiting delete and attempt one had a heartbeat from the outgoing Worker.
After process exit and membership convergence, the same 35 IDs remained.
The first 16 deletes were therefore durable before releasing the lock.

| Handoff | Original run | Retry start | Completed history read |
| --- | --- | ---: | ---: |
| Rust → Go | 01a2c31d-b3db-77d8-bd8f-323df78cf9e0 | 10.023 s | 70.206 s |
| Go → Rust | 01a2c31f-f340-7b4b-8ef3-1378f0c2a654 | 310.641 s | 310.939 s |

Times start at the final blocked observation. Rust shutdown produced a
retryable cancellation and Go produced a heartbeat timeout. Both original
runs completed on the survivor's second attempt with one activity completion
and one workflow completion. The retry removed the remaining 32 eligible
tasks. IDs 900048, 900049 and 900050 stayed together because their batch
contained a live task. The independent live queue retained task 1 at range 7.

Each survivor then scanned again on attempt one. Go repeat
01a2c31e-c9c7-7cfb-b505-0952edce9b2f and Rust repeat
01a2c324-b360-72a4-aa98-6c5a365ad245 removed a newly seeded expired queue
and its task while preserving both controls and their range IDs. Both cron
IDs stayed stable and the surviving History probe succeeded in each arm.

This establishes idempotent final queue and task state across one committed
batch and a graceful shutdown. It does not count physical SQL writes or
cover hard crashes, concurrent producers, or other stores.
