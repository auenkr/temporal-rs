# Worker and SDK follow-up

This candidate starts at `wip/dec29-combined-matching` (`6e5c15197`). Neither this branch nor its Matching base is covered by the earlier watermarks CI. The evidence below comes from the owners' isolated runs.

- Matching commits `eb20fc446` and `77ce69525` isolate the runtime changes from `4962ed0a0` and `835f49249`. The separate comparison commit `6e5c15197` uses the net fixtures through `1fee6889c`. See [arrival](matching-cancel-arrival.md), [retries](matching-cancel-reject.md) and [eager priority](matching-parity.md). The five original cancellation workflows and three follow-ups are manual only.
- `7668bbfc8` integrates `693d6e813..e3e09aaf8` once. [Retained checks](https://github.com/auenkr/temporal-rs/actions/runs/52541403226/job/162559877594) covered 33 workflows, five builds, seven launcher tests, eight guard rejections, 29 artifacts and 88 SDK histories. The above-threshold processor uses the Go system Worker. No scoped Rust relay is included. See [canary limitations](sdk-canary-manual-candidate.md) for the earlier archive, batch and timer results.
- `1dce034e4` adds the [registration checks](worker-parent-registration.md) and [host-based parent identity](worker-parent-identity.md) through `f274236e1`. Other queues retain their prior identity. The parent turnover experiment and relay-specific SQL changes stay separate.
- `a6443cbbf` takes `7d982c3fc..e0c5c43e5` with manual triggers only. It preserves migration count and list bindings. [WaitHandover](worker-wait-handover.md) used a recording History provider. [Startup](worker-preflight.md) checks the system namespace before managers start. [Drain](worker-drain.md) keeps named health observable while joining managers. The [live comparison](worker-drain-live.md) exercised four activity handoffs with simulated lag.

No per-host builder, stock queue activation or live cross-cluster handover is included. The combined branch requires its own validation.
