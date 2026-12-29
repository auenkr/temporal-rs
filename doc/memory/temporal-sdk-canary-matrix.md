# Public SDK canary across all 16 service combinations

After `740e02be0`, take `975d93e35` for the launcher, checker and manual
workflow. [Actions 52458293697](https://github.com/auenkr/temporal-rs/actions/runs/52458293697/job/162280764217)
passed in 12m07s on `016d29a135234419d257cc021b55f92bc8f47aba`.
Manual dispatch returned HTTP 403 and the workflow was absent on the
default branch. The tested commit added only an isolated push trigger,
removed after verification. The retained workflow has no inputs or schedule.

[Artifact 18117104990](https://github.com/auenkr/temporal-rs/actions/runs/52458293697/artifacts/18117104990)
has seven-day retention and SHA-256
`06f15e65346255fea231198ab73e0c40761fc0d7dcfe161655a2708271de512b`.
Its summary lists each actual run ID. Each arm retains per-run histories,
results, namespace-wide visibility, planned roots, process manifests and logs.
The common binaries.sha256 records SDK application, launcher and server hashes.

The four letters denote Frontend, History, Matching and system Worker in
that order. Each role used Go (g) or Rust (r). All passed individually.

| Frontend and History | Matching and Worker gg | gr | rg | rr |
| --- | --- | --- | --- | --- |
| gg | gggg | gggr | ggrg | ggrr |
| gr | grgg | grgr | grrg | grrr |
| rg | rggg | rggr | rgrg | rgrr |
| rr | rrgg | rrgr | rrrg | rrrr |

The same official Go SDK v1.51.0 application ran against fresh PostgreSQL
database pairs and namespaces. Go server pin was
`6f1263af4e13f70502187053004d4680d582e043`. The launcher verified each
role's executable, arguments and PID before and after the application.
Rust system Workers used worker-batch scoped to their own namespace.

Each arm passed three rounds and nine closed runs. Across 48 rounds, 96
runs completed and 48 continued as new. No open, missing, duplicate or
unexpected runs remained. Query responses, exact results, workflow identities,
terminal statuses and ordered application event types matched gggg. All
224 negative controls passed, including substituting the opposite binary
and implementation label for each role independently.

Workflow task scheduling events are excluded from the cross-arm ordering
comparison. Raw histories remain available and failure checks still include
workflow tasks. This is a short sequential functional check. It does not
measure service swaps mid-run, rollback, background system workflow behavior,
direct SQL consistency, additional stores, throughput or soak stability.
