# First bounded Temporal public SDK canary

[Run 52457011754, job 162276561100](https://github.com/auenkr/temporal-rs/actions/runs/52457011754/job/162276561100)
passed on c260410f28ad14faa84648dd9ef94d2887a6cc27, based on
57d99bb5bb7888c1c7fd1f1b6b685ae23fa67eae. See
[cadence-canary-strategy.md](cadence-canary-strategy.md) for the source
comparison and follow-up qualification plan. The temporary branch push
trigger was removed after the run. Use Temporal public SDK canary via
manual workflow dispatch once available on the default branch.
No schedule, external endpoint or production access is required.

[Artifact 18118431533](https://github.com/auenkr/temporal-rs/actions/runs/52457011754/artifacts/18118431533)
has seven-day retention and SHA-256
52ea8f96b25da32d8a8439e39d26fa6ad22f35776af76d75c759f59f2c1ea00d.
The job summary and logs list the 18 run IDs. The artifact contains the
plan, each round's actual root, child and continuation run IDs, query and
result, per-run protobuf JSON histories, visibility page, service manifests,
logs, SDK modules, revisions and executable digests in binaries.sha256.

## Measured service mix

The same standalone SDK executable ran both client and application worker
using go.temporal.io/sdk v1.51.0. Its build manifest excludes Temporal
server modules. A separate launcher uses the existing cluster infrastructure
and checks executable paths and service arguments via /proc at both ends.
The baseline used server pin 6f1263af4e13f70502187053004d4680d582e043.
The candidate used Rust with worker-batch and a dedicated namespace. Each
arm used separate fresh PostgreSQL 17.5 default and visibility databases.

| Arm | Frontend PID | History PID | Matching PID | System Worker PID |
| --- | --- | --- | --- | --- |
| All Go | 13549 | 13548 | 13530 | 13550 |
| All Rust | 22326 | 22325 | 22307 | 22327 |

Each arm started canary-01 through canary-03. Each root answered its query,
received a release signal, fired a timer, completed an activity on attempt
two after the intentional first failure, awaited its named child and
continued as new. The successor returned the exact expected value.
Each arm had three continued-as-new roots, three completed children and
three completed successors. No missing, open, extra or failed executions
remained after the bounded visibility drain.

The independent checker rejected ten mutations per arm covering an empty
plan, missing or duplicate visibility, open or failed rows, malformed or
extra results, reused run IDs, truncated history and wrong service path.
A missing artifact, invalid JSON or duplicate JSON field also fails parsing.
The canary requires the entire visibility set to fit one page of 100.

This measures the public lifecycle in two homogeneous deployments. It
does not establish all mixed combinations, system Worker background task
coverage, production startup defaults, direct SQL invariants, live
rollback, crash recovery, soak behavior or performance.
