# Parent-close registration before scoped Worker polling

Base `adf5dfe78` retains the combined provider and test-dispatch wiring.
Pinned Go `6f1263af4e13f70502187053004d4680d582e043` starts the optional
processor in service/worker/service.go. In parentclosepolicy/processor.go
the system client owns one dedicated queue. workflow.go names its contract.

| Queue | Poll kind | Required name |
|---|---|---|
| temporal-sys-processor-parent-close-policy | workflow | temporal-sys-parent-close-policy-workflow |
| temporal-sys-processor-parent-close-policy | activity | temporal-sys-parent-close-policy-activity |

The Rust scoped Global now checks the assembled registries before spawning
any scanner starter or queue worker on each iteration, including reconfiguration.
The same enablement snapshot controls construction and validation. Disabled
requires no processor queue. Enabled requires exactly one with precisely the
two handlers above in their respective maps. Both names are reserved across
both maps on all other queues. A mismatch returns a fatal runtime error.
The registry iterators expose names only. They cannot prove callback behavior
or detect a prior overwrite of the same map key.

## Remaining activation work

The [scoped processor run](https://github.com/auenkr/temporal-rs/actions/runs/52533001537)
exercised copied signals on a separate eval namespace. The original system
executions stayed at three events. History sends to temporal-system and
Global::isolated rejects that namespace. Keep that restriction and the
server feature, selector and batch exclusion checks. Enabling the entire
Global group there would also start other queues with incomplete providers.

* Integrate the separate metadata preflight from `55723adcc` where absent.
  Successful namespace lookup alone proves neither ownership nor registration.
* Supply a per-host system-client lifecycle independent of eval namespace
  allocation. Bind the dedicated processor only under its enablement gate.
  Go uses temporal-system@host identity. Scoped Rust inherits the manager
  identity. Check all four dynamic poller and execution limits under load,
  including Rust's minimum of one, and system background-high forwarding.
* Prove failure propagation, draining on disable and restart without overlap,
  and automatic delivery of the original above-threshold signal across
  History turnover with no relay. Validate remote forwarding and retry effects.
* Before sharing any additional queues, complete their independent per-kind
  manifests, aliases and provider dependencies. Matching can assign tasks
  before handler lookup. This check covers only the parent-close contract.

## Verification

[Job 162542213356](https://github.com/auenkr/temporal-rs/actions/runs/52536248865/job/162542213356)
passed on `8446cb5e0`. The focused Global suite had 16 passes and three
ignored tests. It required both new registration tests and the existing
shared-namespace rejection to run. Controls cover missing and duplicate
queues, a second queue carrying the same handlers, absent handlers, extra
activity alias, swapped poll kinds and both enablement states. The first
run 52535550793 passed the tests but failed the final formatting diff.
The corrected run passed that check too. The final workflow is manual only.
No Go process, live Matching poll, SQL suite or production activation ran.
