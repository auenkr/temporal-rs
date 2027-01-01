# Standard binary and isolated Worker startup

Go pin `6f1263af4e13f70502187053004d4680d582e043` includes Worker in
`temporal.DefaultServices` and accepts `start --service worker` without a
Worker namespace selector. Its service starts membership, system and
per-namespace managers and configured background processors. The Rust CLI
lists the same default roles but historically rejected Worker unless built
with `worker-batch` and given a runtime selector.

The standard Rust binary now supports the same role command **only for
explicit isolated batch scope**. Set `TEMPORAL_WORKER_BATCH_NAMESPACE` to
`evals-` followed by a canonical lowercase non-nil hyphenated UUID. The
Worker's advertised membership address must be loopback and its default
SQL store must use the existing isolated TCP endpoint check. The optional
batch page size retains the existing bounds. The legacy fixture's
`TEMPORAL_WORKER_FRONTEND_URL=http://127.0.0.1:7233` is tolerated and does
not redirect the shared RPC client. Other Worker overrides are rejected,
including journal, deployment, replication, global and restore controls.

Use a disposable cluster with a dedicated namespace and one externally
controlled owner. Address and name checks cannot prove other pollers are
absent or validate every peer. The manager filters on the exact namespace,
checks placement and runs dummy plus dynamically enabled batcher and scheduler
components. It uses the existing system namespace verification, readiness,
health and shutdown path. No shared system polling or automatic recovery is
enabled. Broader scoped modes still require the feature build. Unscoped
default startup remains blocked pending full Worker parity.

## Same-revision evidence

Both runs used `1c7efb4cef2917bd91f999b1d7704c17882d0c58` atop
`3885078e7`. Branch triggers selected the following modes explicitly during
verification. Both workflows returned to manual dispatch afterward.

* [Standard startup and swap](https://github.com/auenkr/temporal-rs/actions/runs/53147662944)
  corresponds to `worker-batch-swap.yml` with `standard_worker=true`.
  Formatting and 21 Rust CLI and Worker tests passed. The binary refused
  missing scope, temporal-system, evals-*, evals-a,b and default. Both
  directions matched the saved page token on attempt two, processed eight
  pages and fifteen targets with zero duplicates or skips, and linked the
  first replacement write to the blocked request. Go used the pinned role
  startup with fixture overlays for page size and request observation.
* [Fenced recovery](https://github.com/auenkr/temporal-rs/actions/runs/53147663032)
  corresponds to `worker-dual-handoff.yml` with `loss_window=true`. The
  feature build ran namespace runtime tests including the drain regression,
  then exercised explicit reaped-child resolution in both language directions
  and restoration orders. All four artifacts showed 12 denied resolutions,
  two fenced handovers, three distinct releases, 11/11 credits and two
  controls each. SQL verified eleven canceled and three completed per job.
  See [recovery assumptions](worker-dual-handoff.md). The standard binary
  does not provide the feature-only journal or private supervisor.
