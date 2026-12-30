# Buffered History CI build reuse

## When to use a pair

Select a pair in `.github/workflows/buffered-owner.yml` only when both
scenarios are needed on the same commit. A single scenario already
builds once for all its arms and still runs in a single job. Separate
dispatches do not share a build artifact.

| Selector | First fixture job | Second fixture job |
| --- | --- | --- |
| pair-verify | mapped-repair | sender-verify |
| pair-loss-retry | mapped-loss | mapped-retry |
| pair-exhaust-dlq | mapped-exhaust | mapped-dlq |
| pair-exhaust-delta | mapped-exhaust | mapped-delta |
| pair-rollovers | mapped-rollover | mapped-repeat |

Paired jobs share the same Ubuntu image, source revision, Go submodule,
build flags and locked Rust build. The producer runs the union of the
focused tests, including receiver tests when either scenario requires
them. Each consumer checks out the same revision with submodules, checks
the Go pin and verifies the revision and SHA-256 manifest for the four
executables. The archive contains those executables, the manifest, the
revision and two format patches. It expires after one day. If it expires,
rerun the producer with the consumers. There is no lookup across runs.

Each scenario gets its own runner, PostgreSQL services, configuration
and logs. The existing port and database assignments within each job,
deadlines, gates and checks remain in place. Matrix fail-fast is off.
Fetch `buffered-owner-<scenario>` for a pair or `buffered-owner` for
a single. A consumer can queue after the producer finishes. Savings
below concern runner work, not guaranteed wall-clock latency.

## Measured evidence

Two same-SHA pairs of independent dispatches repeated both builds.
Durations use Actions step timestamps and exclude setup and queuing.

| Revision | Run | Scenario | Go build | Rust build and focused checks |
| --- | --- | --- | ---: | ---: |
| 3a931c279 | [52654994281](https://github.com/auenkr/temporal-rs/actions/runs/52654994281) | mapped-exhaust | 22 s | 285 s |
| 3a931c279 | [52654997843](https://github.com/auenkr/temporal-rs/actions/runs/52654997843) | mapped-dlq | 20 s | 289 s |
| e7a135ab0 | [52642978236](https://github.com/auenkr/temporal-rs/actions/runs/52642978236) | mapped-exhaust | 23 s | 240 s |
| e7a135ab0 | [52642981852](https://github.com/auenkr/temporal-rs/actions/runs/52642981852) | mapped-delta | 20 s | 285 s |

* [52664081058](https://github.com/auenkr/temporal-rs/actions/runs/52664081058)
  at 751312dfa passed loss and retry. One 22 s Go step and one 255 s
  Rust step served both jobs. Packaging and upload took 8 s. Downloads
  and verification took 5 s and 13 s. The bundle was 226,513,863 bytes.
  Both jobs skipped compilation and published separate results.
* [52664158550](https://github.com/auenkr/temporal-rs/actions/runs/52664158550)
  at 3be7951d0 passed standalone mapped-delta, skipped the producer
  and retained the original result name.
* [52665913394](https://github.com/auenkr/temporal-rs/actions/runs/52665913394)
  at 7723bb5f0 passed both Verify scenarios. Packaging and upload took
  8 s. Consumer downloads and verification took 7 s and 9 s. The Go
  binary cache missed. With branch setup-go caching disabled the relay
  took 85 s and the tool action took 115 s. Rust took 196 s.

The integration owner supplies `.github/actions/go-server-tools` and
`.github/actions/go-compile-restore` from bcd6c640a (includes 9e0b096bc).
Take only this note and the workflow from the buffered CI branch.
The final workflow checks the pin and runs the tool action before
building the relay so an exact compiler cache restore on a binary miss
can benefit both builds. Only main enables setup-go cache writes.
[52668595811](https://github.com/auenkr/temporal-rs/actions/runs/52668595811)
verified the shared helper separately. The final ordering and manual
dispatch restoration were not rerun together. No full suite was launched.
