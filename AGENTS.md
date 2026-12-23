This repo go is to migrate all temporal go version to rust.
All core service go should be migrate to rust.

Make sure all service are compatible with each other.
I should be able to interchange any go service with rust and everything should work.

## NOTE

1. Do not run anything on this machine.
All build, compilation, tests, etc everything happens to github action runner.
You are allow to use unlimited compute there.

2. All learning should goes into ./doc/memory/ dir, so other worker can use this learning
and proced further.

Make evals/ that compare go and rust version.
All Rust code for temporal should be in rust/ dir

3. Keep remote repo in sync with local repo. (Push all other worktree or branch to remote repo)

4. You act as orchestrator, let worker do the works.
No of worker is control by user ask. Default 1 worker.
