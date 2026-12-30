# Rust release reuse in evals

The evals matrix and focused evals call `.github/actions/rust-release` after
submodule checkout, toolchain setup and the dependency cache. Production
installs `bin/temporal-server` and `bin/registered.txt`. The second variant
takes `variant: worker-batch` and `destination: bin/temporal-server-worker-batch`.
The matrix retains its distinct-executable guard and existing artifact contract.
Focused evals switch the executable only for the Worker comparisons. Scheduler
instrumentation keeps its original Cargo feature commands and separate registry
read. SDK examples, format checks, tests, controls and comparisons still run.

Each key includes the Rust tree (lockfile, build scripts, API gitlink and
vendor), Go gitlink (internal and CHASM protos), action tree, lockfile and
toolchain file checksums, resolved compiler host and version, Cargo and C
compiler versions, runner OS, architecture and image version, release variant
and incremental setting. The production defaults accept no custom Rust flags.
Dirty sources, ignored inputs outside rust/target, mismatched submodule pins,
custom build settings and local Cargo configuration bypass lookup and save.
Cargo reports the executable path even for a custom target directory.

Only main pushes and manual main runs publish. There are no restore keys.
The action checks an exact hit, regular files, executable mode, key and SHA-256
manifest before installation. An invalid entry rebuilds and stays unpublished
under that immutable cache key. Delete the damaged cache or change the recipe
to replace it. Checksums detect corruption, while trust comes from Actions
cache scope and the publishing workflow.

## Focused Actions validation

The disposable proof on `wip/dec30-rust-release-reuse` uses Ubuntu 24.04,
submodules, the pinned toolchain, production and worker-batch. Its extra save
steps write only to that branch's cache scope. There are no dispatch inputs.
The initial pre-integration run was cancelled while queued after the custom
target fix. No local compilation or tests were run.

[Cold run 52666279043](https://github.com/auenkr/temporal-rs/actions/runs/52666279043)
on `000978856` passed with both hit outputs false. The job took 16m52s.
The branch-scoped entries were 38.57 MiB (production with registry) and
41.66 MiB (worker-batch). The corresponding SHA-256 values were

- Registry `de0a198c471be31069a8bcce276b56497c3c3b2ea1d94d8ae758ad3eac463016`
- Production `1645925c3aec3263fee277fa6ca6b8f7a369c8eb77d86e651dfd39bb694c8b24`
- Worker-batch `a0e11acf2919930995017c5bee4b5076bb3d728f2a71a7a160d284ed3fd8af43`

[Hit proof 52669073394](https://github.com/auenkr/temporal-rs/actions/runs/52669073394)
on `9ea622f99` requires both hit outputs true. The disposable workflow was
removed after dispatch to leave only the main publishing path.

The hit job passed in 33s with `production=true worker-batch=true`. The three
reported SHA-256 values matched the cold job exactly. These job durations
exclude queue time. This proof exercised release reuse only. It did not
dispatch full CI, the matrix, or live service comparisons.
