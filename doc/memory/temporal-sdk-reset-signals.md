# Public SDK reset across two signals

Use **Temporal SDK reset across signals** with no inputs. The isolated
[manual workflow](../../.github/workflows/temporal-sdk-reset-signals.yml)
uses the same Go SDK v1.51.0 client and application worker against
pinned Go `6f1263af4e13f70502187053004d4680d582e043` and Rust. The
launcher checks the four server processes and binaries before and after
each arm. Each uses its own disposable PostgreSQL execution and visibility
databases. The artifact is `temporal-sdk-reset-signals`, retained seven days.

## Boundary and independent checks

The [application](../../evals/cmd/sdk-canary/reset.go) queries the open
workflow and waits for a committed task after each signal. It records
the actual completed task ID after `before=A`, sends `after=B` to the
same run and waits for that task to complete too. The reset request
specifies the original run and saved task, using default reapplication.
The application never resends either signal. The returned run must
answer `ready/A/B` before the client signals `finish=C` by workflow ID
alone and gets the result from the returned run ID.

The [public checker](../../evals/scripts/check-sdk-reset.py) compares
the entire common prefix, task schedule/start references, reset cause,
base and new IDs, exact event sequences, signal names and decoded
payloads, returned result and terminal visibility. Eight mutations per
arm exercise the wrong point, changed prefix, wrong lineage, wrong signal,
missing and duplicate events, wrong result and missing visibility.

The [SQL checker](../../evals/cmd/check-canary-sql/reset.go) reads
stopped stores in independent read-only transactions. It checks the old
execution's reset link, the new execution's base ID and last common
event, the sole current pointer, both execution states and both visibility
rows. Both branches occupy the original tree. The checker decodes each
physical batch and compares every event to public history, using the
inherited prefix for both branches. Negative controls change the current
pointer and expected fork point in memory only.

## Scope

This covers one reset of an open, top-level, signal-only workflow with
one ancestor. It does not cover child-initiated reset, pending activities,
updates, signal exclusions, reset request retries, repeated forks, service
replacement, mixed server assignments or other stores. It samples closed
persistence after the launchers stop. It cannot establish atomic visibility
during reset. No production configuration is changed.

## Verified comparison

[Run 52511267057, job 162457371645](https://github.com/auenkr/temporal-rs/actions/runs/52511267057/job/162457371645)
passed at `9f0b241a77cf1629a098b1f70e6e92f8a32ee444`.
[Artifact 18139069739](https://github.com/auenkr/temporal-rs/actions/runs/52511267057/artifacts/18139069739)
has digest `sha256:b0a200eadb116765c486b791053781e4606550c504b97ec2ad7e903d4904828b`.
On 91ec31a0e take **1ea79c47c** and this note. Skip the temporary
trigger. The fixture requires no runtime change.

| Servers | Namespace ID | Original run | Reset and current run |
|---|---|---|---|
| Go | 5b668907-83db-4d7d-bec1-2ff06788020f | 01a2c198-8cb8-7dc1-ad21-d8c9f6195507 | 4be578d2-7044-4212-9681-67e49d08dd2d |
| Rust | 05f0c609-5bb1-4f4d-9c64-5278d2f27b44 | ff8344a8-cbce-4db1-bf7c-75c7864f9c04 | db6a6bc3-7cef-4e72-8f22-9cfc417b6111 |

Both original runs committed tasks at events 4, 8 and 12 and terminated
at 13. The reset preserved events 1–7 including A at 5. Event 8 became
WorkflowTaskFailed with cause RESET_WORKFLOW and the original and new
run IDs. B was reapplied once at 9. After task 12 the new run reported
`ready/A/B`. C arrived at 13 and the run completed at 17 with
`ready/A/B/C`. Each arm matched two stored executions, one current
pointer and two visibility rows. All 16 public and four SQL mutation
checks passed. See summary.txt, sql-gggg.txt and sql-rrrr.txt.
