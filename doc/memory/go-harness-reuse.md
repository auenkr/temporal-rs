# Standard Go evals harness reuse

[Build Go job 163215709503](https://github.com/auenkr/temporal-rs/actions/runs/52735567062/job/163215709503)
restored the Go server and SQL tool in 2 seconds, then spent 101 seconds
building the harness. The matrix now uses the go-harness composite for that
step. It still uploads bin/evals with the server and SQL tool in bin-go.
Focused evals call the same action only when the harness overlay array is
empty. Matching trace, matching_nexus and frontend_nexus keep their direct
builds, including the alternate client modfile, trace windows and evidence.
Server overlay selection remains independent.

The key covers the complete evals Git tree (including go.mod and go.sum),
the pinned go submodule used for both local replacements, the composite tree,
runner image, Go version, target, experiments, cgo settings and compiler.
This deliberately accepts misses for changes to scripts or fixtures inside
evals. Unrelated Rust or documentation changes outside evals can reuse it.
Clean builds use readonly modules, trimpath and disabled VCS stamping so a
different parent commit cannot leave stale revision metadata in the binary.
The harness keeps its own cgo setting. Dirty, ignored or untracked inputs,
a changed Go pin checkout, GOFLAGS, workspace mode or explicit GOEXPERIMENT
select the original uncached build.

Only main push and manual main runs publish. A restore needs an exact key,
regular files, executable mode, a key-bound SHA-256 manifest and matching Go
version, command import path and cgo metadata. A failed check rebuilds from
source. An invalid immutable exact entry must expire or be deleted before
it can be replaced. Outputs and results from service comparisons are never
part of this cache.

## Focused Actions evidence

A disposable push workflow on wip/dec30-go-harness-reuse used Ubuntu 24.04,
submodules, setup-go from go/go.mod with its cache disabled and no dispatch
inputs. Only the cold proof saved a branch-scoped entry. The workflow was
removed after verification.

- [Cold run 52736462391](https://github.com/auenkr/temporal-rs/actions/runs/52736462391/job/163218707450)
  at ad6fd5cdc required hit=false. The harness action took 103 seconds.
- [Fresh runner 52736921208](https://github.com/auenkr/temporal-rs/actions/runs/52736921208/job/163220231995)
  at b016fd2cb required hit=true and checked the installed SHA-256 against
  the cold value. The harness action took 2 seconds.
- Both ran bin/evals run -help and required no key for GOFLAGS=-tags=instrumented,
  an untracked evals/cmd/evals/probe.go and an untracked go/probe.go separately.
- SHA-256 was dd83f670652e1a87af08c61f02d42c27dffbb5874a1f1dbcee4f755408189b88.

These are step durations. The proof did not run live comparisons, overlay
scenarios or the full matrix. Main will seed its own entry after integration.
