# Application recovery with Rust system Worker

[Actions run 52475061782, job 162335700775](https://github.com/auenkr/temporal-rs/actions/runs/52475061782/job/162335700775)
passed at `4a1a5b806ad3c0cd82abea4a4db4739e3e382ea6`.
[Artifact 18124544678](https://github.com/auenkr/temporal-rs/actions/runs/52475061782/artifacts/18124544678)
contains the eight new Rust Worker arms and the paired replay report.
The comparison used [Go Worker artifact 18124404732](https://github.com/auenkr/temporal-rs/actions/runs/52472788340/artifacts/18124404732)
from `5c07e37eb0c9867572e73459e208c46bd89ae521`. The temporary Actions
step verified its name, ID, run, head, digest and extracted revision.
The two runs have different revisions and the same pinned Go server.

## Recovery and persistence

Each role's executable, command, PID and implementation were checked
before and after the SDK application ran. For the Rust system Worker the
launcher also required exactly one TEMPORAL_WORKER_BATCH_NAMESPACE
matching that arm's namespace and retained it as batch_namespace.
This verifies the worker-batch process configuration. It does not
demonstrate batch job execution or general system workflow coverage.

The new arms passed 24 application process SIGKILL recoveries with
distinct replacement PIDs and StartToClose retries, 72 closed runs,
208 SDK rejection controls, 72 dispatch controls and 120 SQL controls.
Each stopped database pair matched nine executions, six current pointers,
nine histories and nine visibility rows. No server process was replaced.

The paired checker replayed both SDK and dispatch validators, checked
SQL summaries and namespace-specific counts, and compared application
results and ordered application events for each fixed Frontend, History
and Matching trio. All eight pairs matched. The two source runs together
cover 48 recoveries, 144 distinct closed runs and 16 namespaces. Repeated
validator output in comparison.txt is replay, not additional service runs.
Replay checks retained SQL reports and does not reopen discarded databases.

## Observed routing

Role order is Frontend, History, Matching, system Worker. Go/Rust pairs
were gggg/gggr, ggrg/ggrr, grgg/grgr, grrg/grrr, rggg/rggr, rgrg/rgrr,
rrgg/rrgr and rrrg/rrrr. No per-root routing differences were observed.
Every arm recorded three eager initial activities, three polled retries,
six normal and twelve sticky workflow deliveries across three roots.
Routing counts are observations, separate from the outcome checks.

## Integration

On `40b83fd8b` take `e49cc3e1d` and these notes. Skip the temporary
trigger and cleanup `7cd922faf`, which restored the manual-only tree.
Select rust_worker=true for the complementary eight arms. The prior
mixed and homogeneous options remain available. Manual execution has
no dependency on the retained artifact. For an Actions comparison
pass the unpacked Go and Rust evidence directories in that order to
`evals/scripts/compare-sdk-workers.py`, with matching GO_SERVER and
RUST_SERVER paths. Verify artifact provenance before replay.
