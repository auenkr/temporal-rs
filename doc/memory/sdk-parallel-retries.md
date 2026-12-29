# Parallel SDK retries and heartbeat progress

The [pinned Cadence retry case](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/retry.go)
starts timeout and failure activities together. It requires a recovered
checkpoint of at least 200 and a failure-lane result of at least three.
The [Temporal workflow](../../evals/cmd/sdk-canary/retry_progress.go)
uses SDK v1.51.0 with one-based attempts and a separate activity ID
inside each checkpoint. This catches cross-activity contamination even
when both attempts have the same number.

| Activity ID | Attempt 1 restored | Attempt 2 restored | Attempt 3 restored | Required outcome |
|---|---|---|---|---|
| failure | absent | `failure/1` | `failure/2` | Return `failure/2` after two retryable RetryProbe errors |
| timeout | absent | `timeout/1` | `timeout/2` | Return `timeout/2` after two heartbeat expirations |
| exhaust | absent | `exhaust/1` | `exhaust/2` | Typed heartbeat timeout with last details `exhaust/3` and maximum attempts reached |

All three activities are scheduled before awaiting results. Each
checkpoint write uses the public synchronous heartbeat call. Timeout
attempts leave completion pending with `activity.ErrResultPending`.
History owns the three-second heartbeat deadline. The test does not
exercise SDK heartbeat throttling, late completion of a sleeping callback
or process replacement. Eager activities are disabled.

Use [SDK parallel retries with heartbeat progress](../../.github/workflows/temporal-sdk-retry.yml)
with fresh Actions databases. The artifact contains per-attempt SDK
receipts, process manifests, the full history and page requests and
responses at sizes 3 and 17. SQL compares branch events, current pointer,
closed mutable state and visibility, requires zero pending activities
and rejects a substituted current run ID. The [checker](../../evals/scripts/check-sdk-retry.py)
checks the single terminal event per activity against its scheduled
and started IDs. The last started event exposes attempt three and the
preceding failure. Intermediate retries are observed through SDK receipts.

## Verified on 2026-12-29

[Paired Actions job](https://github.com/auenkr/temporal-rs/actions/runs/52542454198/job/162563474051)
at `89cb5d87a` passed with Go server `6f1263af4e13f70502187053004d4680d582e043`.
Both arms matched every checkpoint and terminal outcome in the table.
Each had nine callbacks, three durable activity outcomes, 23 events,
one current and one visibility row, no pending activity rows and successful
SDK replay. Scheduling order between callbacks varied.

| Services | Run ID |
|---|---|
| All Go | `01a2c23e-6550-7434-8714-03cd23a7bdc2` |
| All Rust | `da8fd272-71d6-453f-9c34-066a68355cb5` |

[Artifact 18152868674](https://github.com/auenkr/temporal-rs/actions/runs/52542454198/artifacts/18152868674)
has seven-day retention and SHA-256
`e5937962e35b645fc72ef0edf167f715e113ac49b3bb78053050a47059c86bca`.
[Retained verification](https://github.com/auenkr/temporal-rs/actions/runs/52543900762/job/162568479337)
checked the digest, producer and Go revisions, all 34 manual triggers,
and the strengthened checker at `24e195670`. Both arms rejected a
crossed checkpoint, broken cursor, truncated result and missing Matching
role. SQL was read during the producer run only. Integrate the net
change from `e3e09aaf8` through the documented manual branch tip.
