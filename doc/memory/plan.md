# Migration plan

Goal: any Go service (frontend, history, matching, worker) can be replaced by its Rust version in a
running cluster. Scope at the pinned commit is roughly 450k lines of non-test Go, including test
helpers and tools.

Strategy: replace one service at a time and test it against the remaining Go services.

| # | Milestone | Done when (on GitHub Actions) | Status |
|---|---|---|---|
| M0 | Workspace, protobuf codegen, CI, eval harness | Rust workspace is green; harness passes on an all-Go cluster running as four separate processes | in progress |
| M1 | Membership (TChannel + ringpop) | A Rust node joins a Go ring; both report the same members and owners | todo |
| M2 | Config, dynamic config, RPC, errors, logging, metrics, auth | Differential tests against Go pass | todo |
| M3 | Persistence and serialization | Each side reads what the other wrote, on every supported store | todo |
| M4 | Matching | Go cluster with Rust matching passes evals and Go functional tests | todo |
| M5 | Frontend | Same, with Rust frontend | todo |
| M6 | History, including CHASM, HSM, queues, NDC, replication | Same, with Rust history | todo |
| M7 | Worker (system workflows) | Same, plus cross-replay of Go and Rust histories | todo |
| M8 | Tools (`tdbg`, schema tools) and full matrix | All 16 Go/Rust service combinations and mixed-version multi-cluster pass; performance compared | todo |

## Rules

- Nothing is built or tested on the development machine; use GitHub Actions only.
- Unported behaviour must fail loudly (`UNIMPLEMENTED`) and be listed here. No silent stubs.
- Skipped tests are listed here with a reason. A milestone with unexplained skips is not done.
- Commit in small steps and push to `origin/main`.

## Known gaps

Everything from M1 onward.
