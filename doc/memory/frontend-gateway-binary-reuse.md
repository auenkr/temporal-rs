# Gateway binary reuse audit, 30 December 2026

## Manual gateway workflow

[Frontend gateway handoffs](../../.github/workflows/frontend-gateway.yml)
restores the four-arm comparison from 55e3347b3 with workflow_dispatch
only. It requires the gateway probes through 863e2f81a and both shared
actions. Branch commit 014dc7679 stages the unchanged action directories
from 000978856. Skip that prerequisite commit when integrating onto a
branch that already has the actions. No changes to evals.yml, source
overlays, fault jobs or shared action implementations are required.

- Both profiles install the pinned Go server and SQL tool through
  go-server-tools. It checks exact restores, hashes and Go build metadata.
  Clean builds use readonly modules, trimpath and disabled VCS stamping.
  The comparison client is always rebuilt with CGO_ENABLED=0.
- The default dev profile retains the existing locked debug build with
  CARGO_PROFILE_DEV_DEBUG=0 and dependency caching. The production release
  action cannot satisfy this profile. The release choice uses rust-release
  with variant production, including its service registry. Keep profile
  overrides scoped to dev so they cannot disable release reuse. Both
  choices install bin/temporal-server for the process identity checks.
- Shared actions rebuild on misses or rejected restores. Their executable
  cache saves are restricted to main push or manual runs. A branch may have
  no usable entry. Cache checks rely on the Actions cache trust boundary.
  The manifest is a consistency check, not independent producer attestation.
- The gateway-stalled-query artifact keeps the per-arm traces, reports and
  query comparisons. build.txt records checkout, submodule revisions,
  toolchain information, profile and action keys and hits. binaries.sha256
  covers both servers, SQL tool, harness and two gateway fixture configs.
  Recheck it before each arm and after comparison. Release runs also
  retain registered.txt. No scenario input enables instrumented variants.

## Release proof

[Run 52667354109](https://github.com/auenkr/temporal-rs/actions/runs/52667354109)
at 3e70aa49f used a one-time branch push trigger with the release profile.
Commit 07d396b8c restored the manual workflow byte for byte. Both exact
keys missed. The Go tools step took 184 seconds, the fresh client 118
seconds and the production Rust step 876 seconds. All four arms started.
The executable and fixture hashes passed before each arm and after the
comparison. Formatting passed. [Artifact 18208250519](https://github.com/auenkr/temporal-rs/actions/runs/52667354109/artifacts/18208250519)
contains the build decisions, registry, hashes and available traces.

The job failed. Both Go History arms and the Rust History arm starting
with Go Frontend passed. The arm starting with Rust Frontend and Rust
History had swapped to Go Frontend for the unpolled query check. Its
fourth 250m request returned HTTP 499 after 251 ms with
`{"code":1,"message":"Timeout expired"}`. The preceding six calls in
that arm returned the expected HTTP 504 and code 4. The strict check
stopped that arm before recovery and the final cross-arm comparisons.
No retry was dispatched. This demonstrates the cold fallback path only.
Warm restore, net savings and a fully passing release comparison remain
unverified. The following audit timings predate this workflow.

## Original audit

Prioritize the stock Go server and SQL tool. Rebuild the eval client from
the checkout. Consider exact Rust server reuse separately for harness-only
changes. This proposal uses existing jobs and source inspection. No workflow
was changed or dispatched for this audit.

## Where builds repeat

The temporary gateway workflow at 55e3347b3 built one set of executables
before looping over two History and two Frontend implementations. All four
arms reused them against separate databases. The repetition is across runs.
Inspect the removed recipe with
`git show 55e3347b3:.github/workflows/gateway-sticky-reassign.yml`.

The permanent [evals.yml](../../.github/workflows/evals.yml) at 863e2f81a
also builds before the matrix. The frontend_gateway selection in
[production-matrix.sh](../../evals/scripts/production-matrix.sh) runs the
baseline and Rust Frontend candidate. It does not implicitly enable the
four-arm extension. Its Rust executable is release. The focused jobs used
dev with CARGO_PROFILE_DEV_DEBUG=0. Never substitute one for the other.
Both use setup-go with go/go.sum and evals/go.sum, and Swatinem/rust-cache
for the Rust workspace. Both still invoke the builds. The last sampled
job logged a Rust cache miss.

## Candidate savings

Seconds from Actions step started_at and completed_at. Go includes server,
SQL tool and client in one step. Verification includes database setup and
paired scenarios. Queue, checkout, dependency restore, toolchain installation,
formatting and post-job work are excluded. Earlier failing probes count for
build cost only.

| Run | Source | Rust tree | Go combined | Rust server | Verification |
| --- | --- | --- | ---: | ---: | ---: |
| [52653284848](https://github.com/auenkr/temporal-rs/actions/runs/52653284848) | 6ebf144f8 | 87c22f243 | 131 | 156 | 264 |
| [52655035402](https://github.com/auenkr/temporal-rs/actions/runs/52655035402) | 80e0bf8d6 | 1ed1f36c0 | 131 | 171 | 288 |
| [52657974124](https://github.com/auenkr/temporal-rs/actions/runs/52657974124) | bb0a41a52 | 630946884 | 148 | 190 | 306 |
| [52660524885](https://github.com/auenkr/temporal-rs/actions/runs/52660524885) | ee6cc0290 | 5efe16e9c | 175 | 221 | 326 |
| [52662797926](https://github.com/auenkr/temporal-rs/actions/runs/52662797926) | 55e3347b3 | 5efe16e9c | 181 | 228 | 371 |

Build steps totaled 1,732 seconds (28m52s). Comparing `git ls-tree` for
go, rust and evals gives these opportunities if a trusted producer is
accessible and all other build inputs match.

- All five used Go gitlink 6f1263af4e13f70502187053004d4680d582e043.
  After the first build, four combined Go steps total 635 seconds. That
  is an upper bound. All five evals trees differ. The client still needs
  compilation and skipping server builds may leave fewer warm Go packages.
- Only the last two Rust trees match. Reusing the earlier dev executable
  could avoid at most 228 seconds on the final run. Even the formatting-only
  Rust change between the second and third runs invalidates the key.
- The optimistic ceiling is 863 seconds (14m23s) across five runs before
  client cost, restore, verification and publishing. No net saving was
  measured. Separate work branches may have no shared cache access. Do not
  count a prior branch's build as available by default. These measurements
  do not estimate release build times.

## Safe reuse proposal

1. Keep checkout, toolchain setup, submodule validation and scenario guards.
   Allow only a stock recipe on a clean checkout including submodules and
   no untracked build inputs. Use separate versioned keys for Go and Rust.
   Include runner OS, image, architecture, target, actual toolchain versions,
   build commands and effective flags. Refuse prefix matches. Keep existing
   dependency caches for misses.
2. Pair the Go server and schema tool under the full Go gitlink, module
   inputs, Go version, GOOS, GOARCH, CPU target, CGO_ENABLED=0, tags,
   GOFLAGS, linker and VCS stamping settings. Check both ./cmd/server and
   ./cmd/tools/sql outputs. Always build ./cmd/evals from evals with that
   job's settings. The focused recipe sets CGO_ENABLED=0 for the entire
   step while the permanent harness step is separate.
3. Key temporal-server by the complete Rust tree including Cargo.lock,
   manifests, toolchain, build scripts, embedded assets and submodules,
   plus the Go gitlink. Check the actual public API checkout too.
   [temporal-proto/build.rs](../../rust/crates/temporal-proto/build.rs)
   reads Go internal and CHASM protos. Persistence also embeds Go schema
   inputs. Include Cargo configuration, profile overrides, exact features,
   rustc -Vv, Cargo, linker, target, native library environment and RUSTFLAGS.
   Include any external compile-time inputs or bypass reuse.
4. Prefer a trusted producer with immutable, attributable artifacts. Across
   runs require an approved producer repository, workflow, ref, successful
   run and source manifest. Check hashes from trusted provenance before
   execution. A checksum bundled with an arbitrary executable alone cannot
   establish origin. Stage only named files outside the Cargo cache, verify
   modes, install into expected paths and record producer SHA, consumer SHA,
   keys and SHA-256 in results. On a miss or failed validation discard the
   restore and build on the Actions runner. Never publish from untrusted or
   instrumented jobs.
5. Preserve verifiedExecutable, PID and membership checks, fresh databases,
   schema setup, loopback restrictions, formatting, comparisons and evidence
   uploads. Never reuse databases, credentials, traces or comparison results.
   Time server, tool and client separately. Compare cold, exact hit and
   forced miss with identical controls, including upload and restore costs.
   Verify that source, feature, profile and overlay changes force misses.

## Instrumented exclusions

Allowlist stock recipes. EVALS_UNMODIFIED_GO alone cannot prove the
checked-out sources or effective compiler flags are stock.

- Bypass Go executable reuse for overlays, custom modfiles, alternate
  tags, race or coverage flags, source edits and fault injection. Examples
  in evals.yml include Matching tracing, scheduler reverse, Frontend start,
  History peers, Nexus overdue or pending cancellation, and scheduler
  blocker transport. The schema tool builds without those overlays, but
  bypass the pair together for the initial rollout.
- Preserve Frontend Nexus client tracing, Matching Nexus and other harness
  overlays. Keep traced jobs out of the stock producer and consumer paths
  even when a particular server is unchanged.
- Exclude scheduler-callback-fault.py (edits both languages) and
  scheduler-matching-peer.py (edits Rust). Exclude eval-scheduler-chain,
  temporal-history/eval-watcher-timers, temporal-history/eval-scheduler-delivery,
  temporal-history/eval-scheduler-start and worker-batch. The latter rebuilds
  the same release output path later in some jobs. Capture stock outputs
  immediately after the stock build, never from a shared final target
  directory. SDK examples and active_schedule are separate targets.
