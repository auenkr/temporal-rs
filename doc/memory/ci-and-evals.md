# CI and evals

Nothing runs on development machines. All commands below use `gh`.

| Workflow | Runs on | Does |
|---|---|---|
| `ci.yml`, job `check` | pushes to `main` and `worker/**`, pull requests, dispatch | API pin, fmt, clippy with warnings denied, tests, protobuf comparison with Go |
| `ci.yml`, job `evals` | beside `check` | Calls `evals-matrix.yml`: all combinations, see [Lanes](#lanes-of-the-full-evals) |
| `evals-matrix.yml` | from `ci.yml`, dispatch | The full evals. No options |
| `evals.yml` | dispatch, some focused workflows | One scenario, traces, faults, or a choice of Go or Rust per service |
| `persistence.yml`, `membership-interop.yml`, `common-compat.yml`, `matching.yml`, `validation.yml` | pushes to `main` and to `worker/**` (Common only on `m2-*`), dispatch | Each compares one component with Go or tests it with real databases. See below for when |
| `lock.yml` | pushes to `worker/**` that change a `Cargo.toml` or `evals/go.mod`, dispatch | Commits `Cargo.lock`, `cargo fmt`, `go mod tidy` and `gofmt` to the branch, then starts CI |

A push that changes a manifest starts `lock.yml` by itself. If it commits something, it starts CI for
that commit, which cancels the run of the original push. Pull before you push again:

    git pull --rebase

For formatting alone, start it by hand with `gh workflow run lock.yml --ref <branch>`.

Then check a run, including that the tests really ran:

    gh run list --branch <branch>
    gh run watch <id> --interval 60 --exit-status
    gh run view <id> --log | grep 'test result'

All workers share the runners and one GitHub API limit of 5000 requests per hour. Poll every 60 seconds
or slower, with one watch per worker. On HTTP 403, read the message and the `retry-after` and
`x-ratelimit-*` headers (`gh api -i rate_limit`): a secondary limit, caused by many requests in a short
time, clears much sooner than the hourly one. `git push` and `git fetch` still work meanwhile.

GitHub runs at most 20 jobs of this account at the same time; further jobs wait. Seen on 2026-12-29 at 15:24 UTC:
exactly 20 jobs running and six waiting, the oldest for more than eight minutes. Eleven of the 20 belonged to one
dispatch of `evals.yml` with a matrix, and each evals job builds both servers itself, about 14 minutes for Rust. So:

- Run a focused scenario once on the final commit of a step, not after every push.
- For several scenarios on the same commit, build once and share the binaries as `evals-matrix.yml` does.
- Cancel runs whose result nobody needs any more.

### What a run checks

Runs on `main` require full coverage, including verified dispatch reuse as described below.
Runs on other branches compare the branch with its merge base on main
(`.github/scripts/affected.py`) and check:

- clippy and tests of the crates that differ, also through `Cargo.lock` or `[workspace.dependencies]`,
  and of all crates that depend on them;
- the protobuf comparison and the harness tests if `temporal-proto` or `evals/` is affected;
- the evals if `temporal-server`, `evals/`, `evals.yml` or `evals-matrix.yml` is affected;
- everything if `go/`, `rust/third_party/`, the toolchain, `ci.yml` or its scripts differ.

Worker pushes use `worker-components.yml` to select Matching, Membership,
Validation, Persistence, Worker compatibility and (on m2 branches only) Common. The selector reads
the crate lists from those workflows and runs affected.py's merge-base
analysis once. It calls the selected workflows at the event SHA. Only an
explicit false from a successful selector skips a component. Unknown crate
paths, missing manifests and changes to selector infrastructure run all
eligible components. Selector failure also runs all eligible components and
leaves a failed selector check. A synthetic Git history in Actions compares
the decisions against each old component CLI whenever selector logic changes.

Before this, each push to a worker branch started five workflows that each needed a runner to
decide, and the three backlog jobs of `matching.yml` ran on every push, affected or not.

Main pushes and manual focused dispatches retain the original workflows,
job names and independent affected.yml entry points. Worker reusable jobs
are grouped under Worker components with the original component names.
CI/check, PRs, CI/evals, path-specific smoke workflows and exact integration
requirements are unchanged. Use `gh workflow run <file> --ref <branch>`
to force an individual component. A push path filter alone cannot replace
merge-base selection, since merging main can change paths unrelated to the
branch.

A green run whose jobs were skipped tested nothing. The summary then says `This workflow: NOT run`.

A crate that reads files outside its own directory, other than from `go/` and `rust/third_party/`, needs
a dependency on the crate that owns them or a rule in the script.

The comparison is with main and not with the previous push, because a small push would otherwise replace
a failed run with a green one that checked less.

Pushes that only change `doc/` or `*.md` start no run on any branch.

### When a commit may go to main

**A commit needs a complete green run of everything relevant before it reaches main. Skipped is not
passed.**

- The branch must contain the current `origin/main`, and the run must be of that merge. Otherwise the
  crates that the run left out were never tested together with it. The only exception is "Landing on main
  when main has moved" in [plan.md](plan.md): no new run after merging main if the two sets of changes
  are independent. Changes to `.github/`, `evals/`, `temporal-proto`, `temporal-server` or
  `rust/Cargo.toml` never are.
- The summary of the run lists what it checked. A job or step shown as skipped, and a crate that is not
  listed, has no result from this run. That is fine only if the branch does not affect it.
- `evals` does not wait for `check`, so it can be green while `check` is red. The run is green only if both are.
- A commit without a run, because its push only changed docs, has the result of the closest ancestor
  with a run, if only `doc/` and `*.md` differ between the two (`git diff --stat <tested> HEAD`).
- Branches test only a part of the workspace, with only the crate features that this part turns on. Look
  at the run on main after landing. If it fails, fixing it comes before other work.

## Evals

`evals/` is a Go module (`cmd/evals`) that starts frontend, history, matching and worker as four
processes on their default ports, with PostgreSQL and the environment variables of the configuration
template embedded in the server. `scripts/setup-postgres.sh` installs the schema with
Go's `temporal-sql-tool`.

To run with Rust services:

    gh workflow run evals.yml --ref <branch> -f matching=rust -f iterations=20

The baseline is always Go. In CI the candidate is Go too, which shows the noise between two
identical runs. Results are in the job summary and in the `evals` artifact: `baseline.json`,
`candidate.json`, `negative/<service>/result.json` and a log per server process.

- The harness reads `FRONTEND_IMPL`, `HISTORY_IMPL`, `MATCHING_IMPL` and `WORKER_IMPL` (`go` or `rust`).
- The cluster counts as ready when all four gRPC health checks report SERVING and the frontend's
  `DescribeCluster` shows one member in each membership ring.
- A run fails if a scenario fails, a server exits early, or a server does not stop cleanly on SIGTERM.
  Latency differences are only reported.
- The restart scenarios restart one service while a workflow has a pending timer and waits for a
  signal. For the worker service, the signal comes from a batch operation started while it is down,
  because only its system workflows need it.
- The negative check starts each unported Rust service in an otherwise Go cluster and requires exit
  code 1 with the "not implemented" message. When a service is ported, remove it with `-services`.

First complete run, with 14 scenarios passing in both runs and all four negative checks failing as
expected: https://github.com/auenkr/temporal-rs/actions/runs/51402281428. Between those two identical
all-Go runs, p50 differed by up to 27%, so small latency differences mean nothing.

New scenarios go into `evals/internal/scenarios`.

## Lanes of the full evals

`evals-matrix.yml` builds each binary once and shares it as an artifact: `Build Go` (server, SQL tool, harness)
and `Build Rust` (production server, service registry, server with `worker-batch`). Then eight lanes run at the
same time, one per combination of Go and Rust Frontend, History and Matching. Each lane runs on one machine:

1. an all-Go baseline of its own, because latencies of different machines cannot be compared;
2. its combination with the Go Worker, compared with that baseline;
3. the same combination with the isolated Rust Worker, compared with both.

The lane `baseline` has no step 2. It also compares the rendered configurations, lists the Frontend RPCs
and runs the negative check. Each lane uploads `evals-<combination>-attempt-<number>`. The job `All combinations passed` reads
all 23 results and fails if one is missing, did not pass, ran other services than it should, or ran other scenarios.
It checks the commit and the producing attempt recorded in each lane’s upload step. See
[partial rerun verification](evals-attempt-selection.md) for the regression proof.

First run: [52551572677](https://github.com/auenkr/temporal-rs/actions/runs/52551572677) on `308ed946c`, all 23 results
passed with 22 scenarios each. It took 24 minutes from the first job's start, against 89 for the sequential
[52532100787](https://github.com/auenkr/temporal-rs/actions/runs/52532100787). Build Rust took 12 minutes and a lane 6 to 10. It uses up to
nine runners at once and more runner time in total (seven more baselines), so it can take longer when the queue is full.

- A failed lane can be repeated alone: `gh run rerun <id> --failed`. The binaries are kept for three days.
- If the server registers another service, the lanes fail with a message until the list of lanes includes it.
- `ci.yml` and `evals-matrix.yml` save the Rust cache on `main` only. Branches cannot read each other's caches, and
  before this change the caches of all branches together exceeded GitHub's 10 GB, so runs found none.

## Pitfalls

- On an empty database, Go services started at the same moment race to insert the cluster metadata
  row, and the losers exit with `failed to initialize current cluster metadata`
  (https://github.com/auenkr/temporal-rs/actions/runs/51399288981). The harness waits for the first
  service before it starts the others.
- The gRPC health check names of history, matching and worker are not their service names: Go registers
  `temporal.api.workflowservice.v1.HistoryService`, `...MatchingService` and `...WorkerService`.
  Rust must register the same names.
- Pushes made with `GITHUB_TOKEN` do not trigger workflows, so `lock.yml` dispatches CI.
- A workflow can only be dispatched on a branch that contains its file; rebase older branches first.
- On `main`, a running workflow is not cancelled by a newer push, but a queued one is replaced. A
  commit in the middle of several quick pushes may therefore have no result of its own.
- A hanging test blocks later CI runs on `main`, so the test step is limited to 10 minutes. The log of a
  job is only available after it ends; cancel the run to see which test hangs. Network tests need a time
  limit of their own, see [membership.md](membership.md#tests).
- History reports SERVING only about 5 seconds after it has acquired its shards
  (`go/service/history/service.go`), so every cluster start and history restart takes at least that long.
- Do not use `git add -A` in the main checkout. Other workers' worktrees are in `.claude/worktrees/`
  (now ignored), and were once committed as broken submodules.
- `go/go.mod` replaces `go.temporal.io/testx` with a local path. Go ignores that in dependent modules,
  so `evals/go.mod` repeats it.
- The evals step "Compare rendered configurations" requires byte-identical `render-config` output.
  `temporal_common::go::yaml::to_string` therefore follows the style selection of `yaml.v3`
  (`emitterc.go`), including its uneven indentation inside list items.

### Production service selection

Main and manual dispatch always run the full component checks. Core evals read
temporal_server::services::IMPLEMENTED from a Rust example built in Actions.
Auto selects Rust for registered services and Go otherwise. Explicit Go and
Rust overrides are available on manual dispatch. The negative run always
checks exactly the unregistered services. With an empty registry the positive
candidate is all Go. A separate fixture running a subset of frontend RPCs
does not count as a production implementation or change this selection.

Each registered service is exercised alone with Go peers and again in the
combined run. Manual overrides add a run when the selection differs. Each run
has its own schema. The Linux harness checks /proc/PID/exe with os.SameFile
after readiness and records executable and PID. The workflow verifies those
records against the expected binaries. An empty registry explicitly reports
zero production swaps and skips the combined candidate.

### Worker compatibility selection

The old path list missed main 322ae5ed even though the workflow builds
temporal-server with worker-batch. Run both jobs on every non-documentation
push to main and on manual dispatch. Worker branches select temporal-worker
and temporal-server with their transitive dependencies, including optional
SDK dependencies. Any eval change also selects Worker compatibility because
the Go overlays use the shared cluster, CLI, configuration and schema scripts.
The Actions selector test checks the repository manifests and a synthetic
two-hop dependency. Look under Worker components for the sdk and compare
jobs on worker pushes. Manual dispatch stays independent.

## Isolated Rust Worker matrix

Full Evals runs keep the all-Go baseline, seven production swaps and the negative check on the normal binary. The binary with worker-batch then runs all eight Frontend, History and Matching combinations with a Rust Worker. Each gets fresh PostgreSQL databases, a UUID namespace and its own result and service logs under worker_<control>. The harness compares the full general scenario set against both the all-Go baseline and the corresponding Go Worker control. A failed combination fails its lane and does not stop the others.

Only the explicit -isolated-worker flag passes TEMPORAL_WORKER_BATCH_NAMESPACE to the cluster. It requires WORKER_IMPL=rust and the full scenario set. The harness checks executable paths and PIDs, requires a new Rust PID after restart_worker and checks every started batch workflow task and activity against its exact namespace-qualified identity. The SDK worker on the application queue remains separate. Missing or mixed ownership fails the comparison.

This covers the dedicated namespace runtime only. Unrestricted shared production polling, arbitrary namespaces, global system queues, scanners and namespace replication are outside this mode. Those opt-ins are not inherited. Focused scenarios keep their existing selectors. Selecting a general Rust Worker without the isolated mode remains unsupported.

## Full CI scheduling

On main dispatches and explicit full dispatches, the affected job skips
before runner allocation. Check and the two evaluation builds can queue together. Expect
12 successful jobs and one skipped selector on a green full run. Check uses
the workspace, Go harness and proto comparisons. Explicit full dispatches
also compare namespace cleanup. Cache writes remain restricted to main.

On a push to main, the affected job looks for full dispatch evidence before
the builds queue. See [main CI reuse](ci-main-dispatch-reuse.md) for the
required evidence, trusted cache builds and focused regression proof.

Limited runs still compare against origin/main. Both downstream jobs require
a successful selector on that path. An empty package list skips Cargo package
steps. A failed or cancelled selector cannot authorize downstream work.
Keep one active full integration run and batch new changes into the newest
pending candidate. Keep dispatched refs frozen.

### History snapshot backfill

The six cases differ in peer selection and token handling at runtime.
Build the Go server, SQL tool and eval harness once. Build the Rust server
and run the History formatting and remote state tests once in parallel.
Job-local tar archives retain executable permissions. Only the three
receiver jobs download the Rust executable. Each of the six jobs still
starts a fresh PostgreSQL service, initializes both schemas and edits its
own checkout of the dynamic configuration. No database or results are
shared. Both build jobs must pass before the matrix starts.

### Reusing the pinned Go executables

After checkout with submodules and setup-go using go/go.mod, call
`./.github/actions/go-server-tools`. The defaults are bin/temporal-server-go
and bin/temporal-sql-tool. Optional server and sql inputs set destinations.
Build the eval harness independently. Instrumented server builds keep their
own overlays and bypass this action.

Only a push or manual dispatch on main can publish the shared entry. The
Go job in evals-matrix seeds it on a main run. A cold branch builds locally
on its runner. The exact key covers the Go submodule commit and tree
(including local replacements), module pins, Go version, target, CPU settings,
experiments, CGO and both recipe files. Clean builds disable VCS stamping and
trim paths. Dirty trees, custom GOFLAGS or a workspace bypass reuse.
Restores require an exact hit, executable files, matching SHA-256 sums and
Go build metadata. An invalid entry rebuilds both binaries. Caches are
immutable, so rotate the recipe for a damaged shared entry. Setup-go cache
writes in the converted jobs are limited to main. Workflow artifacts remain
separate from the cross-run cache.

### Cache and selector controls

On disposable branch wip/dec30-go-tools-proof-9e0b096bc, run 52664580875
built both binaries on a miss and saved a branch-scoped test entry. Run
52666236239 required an exact hit on a fresh runner. Both runs executed
both help commands and reported identical server and SQL tool hashes
(0253af1b846e and 9e54a2dbe3e7 prefixes). The temporary workflow was
removed. This verifies cross-run reuse on one branch. The production
main-to-branch path still requires a main seed.

Limited probe 52663590533 used the real selector for a workflow-only
change and asserted empty packages, no proto and skipped evals. Full
run 52663569306 skipped the selector. Job 162977596298 logged
PACKAGES=--workspace and CHECK_PROTO=true, and the Go harness, namespace
cleanup and encoding comparison passed.

### Compiler cache on a binary miss

On non-main refs the shared binary action consults the compiler cache only
after a clean binary miss. Call it before building the harness or relay.
On main setup-go already manages that cache. A binary hit bypasses this
helper. A corrupt exact binary entry falls back to a fresh build.

The helper follows actions/setup-go at d8cbb8045 (cache-restore.ts,
package-managers.ts and main.ts). Use runner OS, Node architecture, ImageOS,
installed Go version without the go prefix and the hash of go/go.sum plus
evals/go.sum. Cache path order is GOMODCACHE then GOCACHE. In job
162977596679 these were /home/runner/go/pkg/mod and
/home/runner/.cache/go-build. The observed key was
`setup-go-Linux-x64-ubuntu24-go-1.27.4-7ebcad0fb9108cc40b6db766b642d549b8f122994457856bdc4d49e345045f92`.

A metadata lookup must match exactly before download. There are no
restore keys or save steps. Missing entries and unavailable cache service
leave the normal Go build in place. Updating the binary action metadata
changes its recipe digest, so the first main run seeds a new binary key.

Disposable proof 52668595811, job 162994071588, restored the exact
setup-go entry above. The binary miss including that restore and build
took 187.894 seconds. After removing both installed binaries and their
staging directory, a binary hit took 1.811 seconds. It skipped the
compiler restore, verified both checksums and ran both help commands.
This measures a single runner and does not establish a cold build speedup.
The temporary workflow was removed. SHA-256 values were

* Server `0253af1b846effb885aea78443c30c054bdb8c4ad74372efd35faab9e2fe63f0`
* SQL tool `9e54a2dbe3e75f8d04cf1744a9bda545b7cabc8c921fd63ed60e0617e2ba8cf0`
