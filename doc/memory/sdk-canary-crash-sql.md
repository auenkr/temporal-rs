# Signal-wait SIGKILL recovery and final PostgreSQL reconciliation

[Actions run 52464036267, job 162299551460](https://github.com/auenkr/temporal-rs/actions/runs/52464036267/job/162299551460)
passed at `942abd6b608fc6ca0078e4b7c26061d4150252ac`.
[Artifact 18121860457](https://github.com/auenkr/temporal-rs/actions/runs/52464036267/artifacts/18121860457)
contains the SDK ledgers, process manifests, summary and five
`sql-<arm>.txt` reports under `temporal-sdk-crash`.

Each role was replaced separately. The launcher reaped the Go owner
after SIGKILL during canary-01 and the Rust owner during canary-02.
All eight signal-wait runs remained open across replacement and retained
their public history prefix. The final Go owner handled the rollback.

| Arm | Namespace suffix after evals-canary- | Go PID killed | Rust PID killed | Final Go PID |
|---|---|---:|---:|---:|
| gggg | f6d5edde-421b-4639-b11d-46895d0dd919 | — | — | — |
| frontend | ce97b3f0-f2d3-4ec6-8366-79a5fe4e9833 | 23471 | 23625 | 23682 |
| history | 050e4f69-fabc-4aee-a900-229ce7d8205b | 23841 | 23999 | 24113 |
| matching | 03b01f00-3d8f-442a-95c7-eb86c66c0f8d | 24316 | 24495 | 24592 |
| worker | d7d8b69e-b1dd-4107-a43b-114edbb883ab | 24792 | 24933 | 24987 |

The all-Go control and four replacement arms each verified nine executions,
six current pointers, nine decoded histories and nine visibility rows
after shutdown. Across five isolated database pairs that gives 45 distinct
closed runs, 30 current pointers, 45 histories and 45 visibility rows.
Each checker rejected 15 in-memory SQL mutations, 75 total, in addition
to the 106 SDK and recovery rejection controls.

The SDK observed the open workflows. SQL measured final state only, using
independent read-only snapshots of execution and visibility databases.
This does not establish SQL state at death or in-flight activity recovery.

On `0a46cdd93`, take `96402bca4` once (equivalent `950430ff4`), then
`74ba83431`. The latter adapts `4ff4f67e3` to preserve crash formatting
checks and the opt-in flag. Skip it if the same wiring is already present.
Omit temporary trigger `942abd6b6` and restoration `2171a6056`.
The restored tree matches `74ba83431` exactly. Manual dispatch defaults
to graceful replacement. Select `crash=true` for this case.
