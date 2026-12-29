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
