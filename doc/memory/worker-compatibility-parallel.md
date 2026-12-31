# Worker compatibility wall time

In [serial run 52931595077](https://github.com/auenkr/temporal-rs/actions/runs/52931595077/job/163875627506),
the 928 s drainage and scheduling step included 500.63 s in TestWorkerCLI.
Eight independent service combinations each took about 63 s. The same
step included 165.75 s in TestScheduleTakeover and 123.50 s in paused
migration. Shortening timer windows would change what the comparisons
exercise.

The Worker workflow at 3f39ab7aa builds the same six examples and
worker-batch server once, with the same locked SDK library test. The
producer keeps the sdk job ID and original Rust cache action. Each
live job uses its own PostgreSQL service, loopback ports, checkout and
Go setup with the original dependency paths. The separate registration,
allocation and buffer comparisons remain unchanged.

| Job | Live checks |
| --- | --- |
| handoff | Parent close and activity cancellation |
| dlq | History RPCs, takeover and jobs with each History implementation |
| migration | Four paused migration pairs, global owners, scanner cron, deployment drainage |
| schedule | Schedule takeover, Worker service schedule and Frontend batch replay |
| cli-go | Go Frontend with all four History and Matching pairs |
| cli-rust | Rust Frontend with all four History and Matching pairs |

Each CLI subtest still runs its Go control and Rust candidate together.
All original PASS checks remain, including four explicit CLI assertions
per Frontend. The matrix runs without fail-fast. The check named sdk
requires the producer and matrix to succeed. The migration_only input
retains handoff, DLQ and paused migration and omits the remaining live
checks, matching the original early exit. Component selection and the
separate compare job are unchanged.

The producer uploads a one-day zstd tar with executable modes and a
run/attempt-specific name. Consumers use the producer's artifact ID
and compare the tar SHA-256 to a separate job output before extraction.
They extract into staging and move the completed directory into place.
A missing, expired or corrupt transfer selects the original build
commands on the consumer runner. Build and test failures remain fatal.
There is no cross-run binary lookup or change to existing artifacts.

## Focused evidence

[Worker compatibility 52940450059](https://github.com/auenkr/temporal-rs/actions/runs/52940450059)
passed on attempt one at 3f39ab7aa. All six live jobs verified the
331,491,523-byte archive and skipped the fallback. Packing and uploading
took five seconds. Both SDK library runs reported 124 passed and eight
ignored. Comparing Go test names with repetitions against the serial
run above gave 251 starts before and 252 after. Only TestWorkerCLI
itself occurred an extra time, once per Frontend. Every child case
matched, including all eight CLI combinations. PASS lines, including
the workflow's repeated grep output, differed only by the same parent.
The separate compare job and the final sdk gate passed. The initial
workflow edit ca0b0847b was rejected before any job ran. Use the
corrected revision 3f39ab7aa or later.

Measured wall time was **17m03s** from creation to completion. The
selector and producer waited 72 s and 52 s respectively. The SDK
producer ran for 514 s, the longest live job for 363 s and the final
gate for 3 s. The [prior three main runs](main-push-queue-and-compatibility-cost.md)
took 27m49s, 29m27s and 29m49s. The observed difference from their
median was 12m24s (42%). This is a historical comparison, not a
controlled same-run speedup. Queue and cache conditions vary. A
projection with two seconds of queueing per critical job and otherwise
unchanged durations is about 15 minutes. Parallelism increases total
runner usage. Summed job execution was 2,619 s versus 2,013 s in
52931595077, before billing rounding.

Only the default Worker compatibility dispatch was requested. The
transfer failure path, migration_only selection, reusable caller and
main cache writes were not separately exercised. No full CI dispatch.
