# Attributing early SDK activity retries

The [ungated handoff](sdk-retry-history.md) failed its second SQL
sample. The gated experiment preserved progress but all six second
attempts started before their saved deadlines. Those observations stand.

The [timing workflow](../../.github/workflows/temporal-sdk-retry-clock.yml)
uses the same RetryHandoff workflow, 45-second backoff, three-second
heartbeat timeout and three initial poll permits. Every condition reads
the same open SQL and public Describe fields twice, releases the poll
gate, verifies the same callback progress and typed terminal error, then
checks replay, closed SQL and negative controls. Only History varies.
The other services stay Go. Each arm starts with fresh databases.

| Control | History process between samples |
|---|---|
| none | Same PID, five-second wait approximating the handoff interval |
| same | Graceful stop and restart with the same executable and a new PID |
| swap | Graceful stop and replacement with the opposite implementation |

The runner instruments its disposable checkout before building Go and
Rust. No production sources are modified in the branch. The independent
[source review](https://github.com/auenkr/temporal-rs/blob/6a5f41e077c8b03ad9b8a32ba583ec3cfd189296/doc/memory/sdk-retry-source-audit.md)
covers transfer eligibility, queue checkpointing and the stale Go retry
timers seen in the earlier experiment.

## Reading the evidence

* M5_DISPATCH records the sending History log, dispatch kind, scheduled
  event ID, queue task ID, stamp and wall time immediately before the send.
* M5_ADD records Go Matching ingress and shard. M5_POLL records Matching
  issuing RecordActivityTaskStarted after selecting work for the poll.
  M5_ACCEPT ties that request ID to a successful response. M5_STARTED
  records the request clock and server times. The response clock would
  identify a different operation.
* [The checker](../../evals/scripts/check-retry-clock.py) joins within an
  arm and run by event, task clock and stamp. It requires the Matching
  shard to match SQL, and the server start to equal the SDK start.
  CurrentAttemptScheduledTime must match the persisted next-attempt time.
  The original SDK ScheduledTime would give an incorrect timing offset.
* The final timing step rejects every negative start-minus-due offset.
  Progress, dispatch identification and deadline compliance are separate
  observations. Missing joins cannot count as on-time delivery.

## Observations at c7f046712

[Run 52549414875](https://github.com/auenkr/temporal-rs/actions/runs/52549414875)
failed the strict deadline check in both restart jobs. All three jobs
passed the SDK, SQL, replay and attribution steps. The no-restart
job 162587522771 produced artifact 18157473423, same-language
162587522107 produced 18156144401 and cross-language 162587522786
produced 18157363095. The initial History is Go in gggg and Rust in grgg.

| Control | Initial arm | Activity | First task | Second task | Source | Start minus SQL due (ms) |
|---|---|---|---:|---:|---|---:|
| none | gggg | failure | 1048593 | 1048608 | retry | 3.173 |
| none | gggg | timeout | 1048594 | 1048611 | retry | 9.118 |
| none | gggg | exhaust | 1048595 | 1048612 | retry | 3.990 |
| none | grgg | failure | 1048603 | 1048619 | retry | 6.792 |
| none | grgg | timeout | 1048604 | 1048622 | retry | 11.057 |
| none | grgg | exhaust | 1048605 | 1048623 | retry | 6.349 |
| same | gggg | failure | 1048604 | 1048604 | transfer | -35483.189 |
| same | gggg | timeout | 1048605 | 1048605 | transfer | -38509.236 |
| same | gggg | exhaust | 1048606 | 1048606 | transfer | -38506.199 |
| same | grgg | failure | 1048592 | 1048592 | transfer | -34982.942 |
| same | grgg | timeout | 1048593 | 1048593 | transfer | -38972.160 |
| same | grgg | exhaust | 1048594 | 1048594 | transfer | -38977.568 |
| swap | gggg | failure | 1048593 | 1048593 | transfer | -33980.529 |
| swap | gggg | timeout | 1048594 | 1048594 | transfer | -37972.253 |
| swap | gggg | exhaust | 1048595 | 1048595 | transfer | -37979.859 |
| swap | grgg | failure | 1048603 | 1048603 | transfer | -34508.637 |
| swap | grgg | timeout | 1048604 | 1048604 | transfer | -38469.038 |
| swap | grgg | exhaust | 1048605 | 1048605 | transfer | -38473.017 |

Every second start without a restart used a new retry task. All twelve
second starts following restart used the first transfer's clock and stamp
zero. The replacement History log records a fresh dispatch before a new
Matching ingress, poll and start. This establishes redelivery of the original
transfer and excludes the retry timer as the winning task. Multiple Matching
Add entries can share the same clock, so the winning physical copy is
ambiguous. The effect also occurred with the same implementation on
both sides. See the [independent analysis](https://github.com/auenkr/temporal-rs/blob/d9eb1f96b/doc/memory/sdk-retry-clock-attribution.md).

[Retained job 162600919350](https://github.com/auenkr/temporal-rs/actions/runs/52553272449/job/162600919350)
verified digests, producer and Go revisions, 36 manual triggers, repeated
the SDK evidence checks and reproduced all 18 clock records byte for byte.
Missing Matching adds, missing starts, impossible poll release and changed
SQL due each failed on all three archives. This does not change the producer
deadline failures. Take the net range from e2a816ccb through manual code
c35d86f9a and these notes.

## Opt-in activity retry stamp increment

[Actions 52557626778, job 162616165580](https://github.com/auenkr/temporal-rs/actions/runs/52557626778/job/162616165580)
passed both swap directions in one build at `73db67bbb`.
[Artifact 18160767043](https://github.com/auenkr/temporal-rs/actions/runs/52557626778/artifacts/18160767043)
has SHA-256 `e31a3baa841267db606782efe119a6b080d25a695126e11a0312e056d459252f`.
Use the `stamp` input on the manual timing workflow. The default
still exercises the original three conditions. No service defaults
changed. Integrate the net delta from `4b3934e42` through manual code
`0f0cd1859` and this note.

The first [fixture attempt](https://github.com/auenkr/temporal-rs/actions/runs/52553974914)
failed before replacement because both writers persisted stamp zero.
Appending the option after the existing empty YAML map did not enable
it. The corrected runner writes one validated mapping with
`system.enableActivityRetryStampIncrement` true. Both History owners
read the same file. The before and after SQL samples require stamp one
on attempt two and a unique corresponding retry timer for each activity.
The timer's run, workflow, namespace, event, attempt, stamp and task ID
must agree, with visibility time within two milliseconds of the saved
due time for storage precision. The deadline assertion uses the original
nanosecond due time with no tolerance for an early start.

| History | Activity | First transfer, stamp 0 | Stored and consumed timer, stamp 1 | Next timer, stamp 2 | Attempt two start minus due (ms) |
|---|---|---:|---:|---:|---:|
| Go → Rust | failure | 1048593 | 1048609 | 2097157 | +9.055 |
| Go → Rust | timeout | 1048594 | 1048612 | 2097167 | +8.592 |
| Go → Rust | exhaust | 1048595 | 1048615 | 2097170 | +8.386 |
| Rust → Go | failure | 1048592 | 1048609 | 2097157 | +4.373 |
| Rust → Go | timeout | 1048593 | 1048612 | 2097168 | +5.145 |
| Rust → Go | exhaust | 1048594 | 1048613 | 2097169 | +9.239 |

The new History owner consumed each original writer's stamp-one timer.
It also generated and dispatched stamp-two retries, with all third
starts at or after their server due times. Run IDs were
`01a2c28a-9aa6-793e-8415-fe4afb0097c3` and
`bd6ec9e1-147f-4cec-9979-71c96e46b4bb` respectively. Task IDs repeat
across databases and must be joined within each run.

After the second SQL sample the launcher submitted a stale event-five
copy with the original transfer clock and stamp zero to Go Matching.
In both directions the replacement rejected the start with current
stamp one and Matching took its obsolete-task drop path. Before poll
release, all six attempt-one completion tokens returned NotFound. Each
arm retained nine SDK callbacks, three durable outcomes, successful
history replay, closed SQL cleanup and seven negative controls.

This is a focused intervention with Go Matching and consistent settings
on both owners. It does not cover a reader-only rollout, existing
stamp-zero rows, Rust Matching, resets, pause/resume or replication.
The default-mode failures above remain unresolved under those defaults.
