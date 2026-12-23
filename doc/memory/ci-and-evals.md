# CI and evals

Nothing runs on development machines. All commands below use `gh`.

| Workflow | Runs on | Does |
|---|---|---|
| `ci.yml` | pushes to `main` and `worker/**`, pull requests, dispatch | `lint` (API pin, fmt, clippy with warnings denied), `test`, `proto-compat` |
| `evals.yml` | same, skipped on branches that cannot change the result | Go baseline, candidate, comparison, negative check |
| `lock.yml` | pushes to `worker/**` that change a `Cargo.toml` or `evals/go.mod`, dispatch | Commits `Cargo.lock`, `cargo fmt`, `go mod tidy` and `gofmt` to the branch, then starts the other two |

A push that changes a manifest starts `lock.yml` by itself. If it commits something, it starts CI and
evals for that commit, which cancels the runs of the original push. Pull before you push again:

    git pull --rebase

For formatting alone, start it by hand with `gh workflow run lock.yml --ref <branch>`.

Then check a run, including that the tests really ran:

    gh run list --branch <branch>
    gh run watch <id> --interval 60 --exit-status
    gh run view <id> --log | grep 'test result'

All workers share one GitHub API limit of 5000 requests per hour. Poll every 60 seconds or slower, with
one watch per worker. When the limit is used up, every `gh` command fails with HTTP 403 until the time
that `gh api rate_limit` shows; `git push` and `git fetch` still work.

### When evals are skipped

On worker branches and pull requests, the `changes` job compares the branch with its merge base on
main (`.github/scripts/evals-needed.py`). The evals are skipped if only these differ: `doc/`, `*.md`,
`ci.yml`, `lock.yml`, crates that `temporal-server` does not depend on, and `Cargo.lock` entries the
server does not use. A skipped run is green, so look at its summary before calling the evals green.
Runs on main and runs started by hand are never skipped.

The comparison is with main and not with the previous push, because a docs-only push would otherwise
hide a failed run of the push before it.

## Evals

`evals/` is a Go module (`cmd/evals`) that starts frontend, history, matching and worker as four
processes on their default ports, with PostgreSQL and the environment variables of the configuration
template embedded in the server. `scripts/setup-postgres.sh` installs the schema with
Go's `temporal-sql-tool`.

To run with Rust services:

    gh workflow run evals.yml --ref <branch> -f matching=rust -f iterations=20

The baseline is always Go. On pushes the candidate is Go too, which shows the noise between two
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

## Pitfalls

- On an empty database, Go services started at the same moment race to insert the cluster metadata
  row, and the losers exit with `failed to initialize current cluster metadata`
  (https://github.com/auenkr/temporal-rs/actions/runs/51399288981). The harness waits for the first
  service before it starts the others.
- The gRPC health check names of history, matching and worker are not their service names: Go registers
  `temporal.api.workflowservice.v1.HistoryService`, `...MatchingService` and `...WorkerService`.
  Rust must register the same names.
- Pushes made with `GITHUB_TOKEN` do not trigger workflows, so `lock.yml` dispatches CI and evals.
- A workflow can only be dispatched on a branch that contains its file; rebase older branches first.
- On `main`, a running workflow is not cancelled by a newer push, but a queued one is replaced. A
  commit in the middle of several quick pushes may therefore have no result of its own.
- A hanging test blocks later CI runs on `main`, so the test step is limited to 10 minutes. The log of a
  job is only available after it ends; cancel the run to see which test hangs. Open case:
  `reaches_a_caller_that_no_longer_accepts_through_its_connection` in `temporal-tchannel` hung in
  https://github.com/auenkr/temporal-rs/actions/runs/51403229622 but passed in later runs of the same code.
- History reports SERVING only about 5 seconds after it has acquired its shards
  (`go/service/history/service.go`), so every cluster start and history restart takes at least that long.
- Do not use `git add -A` in the main checkout. Other workers' worktrees are in `.claude/worktrees/`
  (now ignored), and were once committed as broken submodules.
- `go/go.mod` replaces `go.temporal.io/testx` with a local path. Go ignores that in dependent modules,
  so `evals/go.mod` repeats it.
- When the GitHub API answers 403, read the message and the `retry-after` and `x-ratelimit-*` headers
  (`gh api -i rate_limit`). A secondary limit, caused by many requests in a short time, clears within
  minutes, much sooner than the hourly limit. Poll a run every 60 seconds or slower, with one watch per
  worker: `gh run watch <id> --interval 60 --exit-status`.
- The evals step "Compare rendered configurations" requires byte-identical `render-config` output.
  `temporal_common::go::yaml::to_string` therefore follows the style selection of `yaml.v3`
  (`emitterc.go`), including its uneven indentation inside list items.
