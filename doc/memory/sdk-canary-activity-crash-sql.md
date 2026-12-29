# In-flight activity SIGKILL and final PostgreSQL reconciliation

[Actions run 52465557893, job 162304578092](https://github.com/auenkr/temporal-rs/actions/runs/52465557893/job/162304578092)
passed at `dbf32f0416d0cba63cc088601480eef672a5fd07`.
[Artifact 18121249552](https://github.com/auenkr/temporal-rs/actions/runs/52465557893/artifacts/18121249552)
is `temporal-sdk-activity-crash`. Compare each `sql-<arm>.txt` with its
arm's SDK ledger and the live callback, Describe, death and history records.

The application worker held Retry attempt two after the intentional
first failure. Each handoff required the same open run, one started Retry
on attempt two, a preserved history prefix and no early completion.
The final history linked schedule, start and completion to the expected
attempt-two result. The launcher reaped Go during canary-01 and Rust
during canary-02. Only the selected role changed each time.

| Arm | Namespace suffix after evals-canary- | Killed Go PID | Killed Rust PID | Final Go PID |
|---|---|---:|---:|---:|
| gggg | 5aedb12e-8d5c-4069-8611-c4dba4dcd780 | — | — | — |
| frontend | e781abe9-9f14-41f6-a650-9f13507c9071 | 23113 | 23275 | 23333 |
| history | 278139da-159c-45f5-969f-643a36dbb42c | 23490 | 23671 | 23791 |
| matching | d7293a42-92b6-4e3d-991e-25d998849f71 | 23992 | 24159 | 24257 |
| worker | 903359c9-6092-4688-8ae4-2b1c88aa06b8 | 24431 | 24610 | 24645 |

All eight recoveries passed with 45 distinct closed runs and 170 SDK
rejection controls. After shutdown, every arm including the Go control
verified nine executions, six current pointers, nine decoded histories
and nine visibility rows. Each rejected 15 SQL mutations, 75 overall.

Open state came from public APIs. SQL used separate read-only snapshots
after shutdown and cannot establish pending rows at the instant of death.
Application worker death, lost completion replies, simultaneous failures
and atomic cross-database reads remain outside this comparison.

On `860c0050d`, take `96402bca4` and `74ba83431` once each (branch
equivalents `3faa3e3d2` and `0cd0fa2e2`). Both are shared with the
signal-wait crash SQL check. If already integrated, only these notes
are needed. Omit the temporary trigger and its removal `2c2d9e9c5`.
The restored tree matches `0cd0fa2e2`. Manual `activity_crash=true`
enables the held activity and implies SIGKILL. Both flags default off.
