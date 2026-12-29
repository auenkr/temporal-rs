# Scoped Worker providers and manual canaries

The [visibility candidate](dec29-combined-visibility.md) remains frozen at `03f102937`. Its notes branch `1eb0bfc7` includes the SDK evidence through `95d28418c`. The new candidate starts at those notes. The corrected proof ref is `wip/d29-providers-ci2` at `bffe90552a39e1ff7f50fec3a75542735ed2efc0`.

## Integration order

1. `839ee04c` applies the Worker delta from `a53f9a826..c4086148d` once. Both the server and Global retain migration counts and listing. The scoped deletion metadata registration receives the Nexus endpoint reader. Five comparison workflows retain manual dispatch only.
2. `476ceb42` applies `95d28418c..1adadcb3f` once. This includes the manual recovery matrix, explicit and query batch cancellation, page caps, open cursors, graceful and abrupt History changes, and append boundaries. Do not stack the original launcher patches on top.
3. [First check](https://github.com/auenkr/temporal-rs/actions/runs/52501176323/job/162423230457) on `wip/d29-providers-ci` passed build, tests and Go checks but failed Clippy on a redundant test closure. Service comparisons were skipped. `bffe90552` passes the encoder directly to map without changing assertions or lint settings.

## Evidence and limits

On `bffe90552`, [checks](https://github.com/auenkr/temporal-rs/actions/runs/52503898768/job/162432595106) passed formatting, Clippy, build, tests, the Go harness, cleanup parity and protobuf comparison. [PostgreSQL evaluations](https://github.com/auenkr/temporal-rs/actions/runs/52503898768/job/162442653868) passed the Go baseline, individual and combined swaps, unported service and production guards and all eight isolated Worker comparisons. [Artifact 18141803871](https://github.com/auenkr/temporal-rs/actions/runs/52503898768/artifacts/18141803871) retains the output. Matching acceptance, Matching coverage and timing audit were skipped.

The Worker source comparisons cover [protected namespaces](worker-protected-registration.md), [Nexus validation](worker-nexus-validation.md), [read-only PostgreSQL paging](worker-nexus-storage.md), [cache interval](worker-cache-interval.md) and [visibility](worker-reclaim-visibility.md). The last comparison used a test counter with six paired cases and four Rust guards. Real reclaim counts, workflow activation and namespace deletion are outside this evidence. The server does not install the optional reclaim counter.

The [canary replay](https://github.com/auenkr/temporal-rs/actions/runs/52484851649/job/162368158114) built the tools and checked 20 retained sources and twelve manual workflows. It did not run new service comparisons. See [the canary inventory](sdk-canary-manual-candidate.md) for individual results. The append fixtures cover one direction per boundary. The optional paused schedule changes, later batch chain and page token provider are outside this revision.

## Separate next candidate

`wip/dec29-combined-history-page` at `145cf7647` starts from `bffe90552`. It includes `80767b680` once as `d19bfb654`, the focused tests from `4b9b13812`, and the final manual page workflow. Skip the equivalent runtime changes in `ccfd5c385` and `7c41fcb58`. The manual canary delta through `30e3daca9` includes six-page batch chains, reverse and split appends and cold readers. Its History engine file and canary commands match the owner's revision.

The [focused source tests](https://github.com/auenkr/temporal-rs/actions/runs/52506946736/job/162442800127) passed four cases. The old single read failed three. [Retained replay](https://github.com/auenkr/temporal-rs/actions/runs/52506982407/job/162442919518) covered fourteen manual workflows, including 18 cold runs and 82 controls. Neither result is a full CI run on the next candidate. Later reclaim SQL, ensure retries and SDK reset experiments remain separate.
