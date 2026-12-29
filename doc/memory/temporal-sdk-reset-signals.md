# Public SDK reset across two signals

Use **Temporal SDK reset across signals** with mixed disabled for the original pair. The isolated
[manual workflow](../../.github/workflows/temporal-sdk-reset-signals.yml)
uses the same Go SDK v1.51.0 client and application worker against
pinned Go `6f1263af4e13f70502187053004d4680d582e043` and Rust. The
launcher checks the four server processes and binaries before and after
each arm. Each uses its own disposable PostgreSQL execution and visibility
databases. The baseline artifact is `temporal-sdk-reset-signals`, retained seven days.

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
replacement, arbitrary server assignments or other stores. It samples closed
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

## Frontend and History combinations

On 83aa1175a take **53945a17c** and this update. The manual workflow
defaults to the original two homogeneous arms. Select `mixed=true` for
five fresh arms and artifact `temporal-sdk-reset-mixed`. The first
two letters denote Frontend and History. The last two denote Matching
and system Worker. The SDK application worker remains Go in every arm.

The verification branch spent service time only on grgg, rggg and
rrgg. It verified the name, run, revision, Go pin and SHA-256 digest
of artifact 18139069739 before replaying gggg and rrrr. Use the
original archive for those two directories and SQL reports. The new
archive contains retained-meta.json, the three new directories and SQL
reports, and a combined summary. Replaying saved SQL reports cannot
repeat the original database reads.

The checker requires disjoint run IDs, namespace names and database
namespace IDs. For each arm it binds the SQL summary's original, reset
and current IDs to the public ledger and expects the exact fork and
row counts. It substitutes the old current ID to check rejection.
This supplements the eight public controls and two in-memory SQL
controls per arm. The launcher and database reader reject assignments
outside the five supported combinations.

[Run 52513178426, job 162463764297](https://github.com/auenkr/temporal-rs/actions/runs/52513178426/job/162463764297)
passed at `ae41a11ed1ca3fcafa3453385f954943f598cbdb`.
[Artifact 18142350828](https://github.com/auenkr/temporal-rs/actions/runs/52513178426/artifacts/18142350828)
has digest `sha256:96245c88b3c38ec7f3649bd85680dcc69ec76309ab15b235d57ab1ec82686060`.

| Fresh arm | Database namespace ID | Original run | Reset and current run |
|---|---|---|---|
| grgg | 6eca4bb9-07bb-4af2-b157-f1b70c38532f | 375006cb-7068-4a3f-acc8-4b6b956fe56b | 3ab45c28-9403-4022-8dbb-57b06485fa30 |
| rggg | 27b7a929-4d6a-4289-b463-022ebed998ff | 01a2c1a1-b9e3-7699-a66f-5b33f721ba57 | 10fb90d1-ae1c-4f7f-847d-7554be37ad1b |
| rrgg | ae82043e-5e9e-464c-9285-bd11deff8033 | 5921c388-5eac-4ecc-928b-23466defb92d | 0ef6dcd0-a8a3-4be5-9733-dc84db7f1934 |

All five arms preserved seven events, forked at eight, reapplied B once,
terminated the original at 13 and completed at 17 with `ready/A/B/C`.
The combined check passed 40 public and five SQL summary mutations.
Six SQL mutations ran against the three fresh snapshots. Four more had
passed in the original homogeneous job. The checker rejected the
homogeneous archive alone in mixed mode and produced identical summaries
with separate directories and with one combined directory.

To replay these archives, use `check-sdk-reset.py MIXED --mixed --homogeneous BASELINE`
with the original GO_SERVER and RUST_SERVER paths. Future manual mixed
runs use one directory and only `--mixed`. That five-fresh-arm dispatch
was not repeated. These are static assignments, with no process swap.
