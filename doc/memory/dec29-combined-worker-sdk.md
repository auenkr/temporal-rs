# Worker and SDK follow-up

This candidate starts at `wip/dec29-combined-matching` (`6e5c15197`). Neither this branch nor its Matching base is covered by the earlier watermarks CI. The evidence below comes from the owners' isolated runs.

- Matching commits `eb20fc446` and `77ce69525` isolate the runtime changes from `4962ed0a0` and `835f49249`. The separate comparison commit `6e5c15197` uses the net fixtures through `1fee6889c`. See [arrival](matching-cancel-arrival.md), [retries](matching-cancel-reject.md) and [eager priority](matching-parity.md). The five original cancellation workflows and three follow-ups are manual only.
- `7668bbfc8` integrates `693d6e813..e3e09aaf8` once. [Retained checks](https://github.com/auenkr/temporal-rs/actions/runs/52541403226/job/162559877594) covered 33 workflows, five builds, seven launcher tests, eight guard rejections, 29 artifacts and 88 SDK histories. The above-threshold processor uses the Go system Worker. No scoped Rust relay is included. See [canary limitations](sdk-canary-manual-candidate.md) for the earlier archive, batch and timer results.
- `1dce034e4` adds the [registration checks](worker-parent-registration.md) and [host-based parent identity](worker-parent-identity.md) through `f274236e1`. Other queues retain their prior identity. The parent turnover experiment and relay-specific SQL changes stay separate.
- `a6443cbbf` takes `7d982c3fc..e0c5c43e5` with manual triggers only. It preserves migration count and list bindings. [WaitHandover](worker-wait-handover.md) used a recording History provider. [Startup](worker-preflight.md) checks the system namespace before managers start. [Drain](worker-drain.md) keeps named health observable while joining managers. The [live comparison](worker-drain-live.md) exercised four activity handoffs with simulated lag.

No per-host builder, stock queue activation or live cross-cluster handover is included.

## Corrected full CI

[Checks](https://github.com/auenkr/temporal-rs/actions/runs/52545147761/job/162572817858) passed on `e3132821b5e0a95ef1bd37b57fbb004242f81faa`, including Clippy. [PostgreSQL evaluations](https://github.com/auenkr/temporal-rs/actions/runs/52545147761/job/162580510003) passed the Go baseline, service swaps, unported service and production guards, and all eight isolated Worker comparisons. [Artifact 18160513461](https://github.com/auenkr/temporal-rs/actions/runs/52545147761/artifacts/18160513461) retains the output. Matching acceptance, Matching coverage and timing audit were skipped. The later per-host revision has separate evidence.

## First combined check

[Job 162564117587](https://github.com/auenkr/temporal-rs/actions/runs/52542635601/job/162564117587) on `cf1f2520d` failed Clippy at system_namespace/tests.rs line 88. The invalid protobuf test borrowed an array that already implements the required trait. Formatting, build, Rust tests, Go harness, cleanup parity and protobuf comparison passed. Evaluations were skipped. The separate correction removes only the needless borrow and retains the malformed byte and expected failure.
