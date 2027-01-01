# Combining the two scoped Worker candidates

Use the final tip of `wip/jan01-worker-compat-8be8b927b` as one merge into
an integration branch. For a squash, apply the complete net diff from
`8be8b927ba229a628770e78a851cace3889e92a4` to that tip. Avoid applying either
parent again. The parents are ECS `51f6be798` and batch `69d897d67`.
The intermediate test commit contains a temporary branch trigger. Only the
final tree should be integrated.

The sole conflict was `temporal-worker/Cargo.toml`. Keep one optional SQLx
0.8.6 dependency with PostgreSQL and Tokio and one lockfile reference.
`batch-journal` adds SQLx native-root Rustls support and gates the recovery
module, activity hooks and planned handoff example. `ecs-loopback-eval`
selects SQLx and optional reqwest independently. Neither feature is a default.
Keep the explicit feature arguments in the three manual journal workflows.

* For [batch recovery](worker-runtime-journal.md) build `temporal-server`
  with `--features worker-batch,temporal-worker/batch-journal`. Without this
  feature the URL has no effect. With it the operator still has to provision
  the schema and supply the URL. Preserve [exclusive supervision and admission
  fencing](worker-planned-handoff.md) through replacement.
* For the [loopback supervisor](worker-controller-ecs-integration.md) use the
  deployment provider workflow with `controller_lifecycle=ecs-loopback` and
  `public_delete=false`. The test driver owns its private processes. No shared
  polling, automatic takeover or real cloud access is enabled.
* The two protocols have separate state and authority. Building them together
  does not make an ECS receipt a batch handoff permit. Regression jobs use
  separate disposable environments. They do not establish concurrent control
  over one deployment or solve the [stock mixed crash limit](worker-mixed-journal.md).

## Focused verification

[Run 53075812815](https://github.com/auenkr/temporal-rs/actions/runs/53075812815)
on `5f7dd409b18d7a3f6832efe324f7b364c4bb2ccf` finished with 13 successful
jobs across two attempts. Go was pinned at `6f1263af4e13f70502187053004d4680d582e043`.
The temporary workflow combined the focused journal matrix from `55732d1e5`
with the ECS loopback job. It checked Worker formatting and locked all-target
Clippy with `-D warnings` for default, journal, ECS and both features.
Both runtime suites used the combined features.

* The batcher filter passed 19 tests with one ignored. Disabled, clean,
  foreign winner, missing intent and offline scenarios passed. Go and Rust
  sources exercised stable, new-ID and same-ID replacement under visibility lag.
* The Go-source same-ID case [first failed](https://github.com/auenkr/temporal-rs/actions/runs/53075812815/job/164353811680)
  before replacement. The source checkpoint had four successes with five
  visible cancellations. The fixture timed out waiting for the exact boundary
  and never published `stopped.json`. Only that job was retried. It
  [passed unchanged](https://github.com/auenkr/temporal-rs/actions/runs/53075812815/job/164359478019).
  The timing sensitivity remains. Artifacts 18376537750 and 18377205864
  distinguish the two attempts.
* The ECS artifact had an empty format patch and passing Go and Rust loopback,
  PostgreSQL claims, claim promotion, planned cutover and private ECS groups.

The final follow-up removes only the temporary workflow and updates notes.
No full CI was requested or run for this check.

## Transient recovery integration above b1300d86a

For an integration branch already at `b1300d86a`, apply the net diff to the
final tip of `wip/jan01-worker-transient-b1300d86a`. This includes
`e92c6f866c1070127ed68da84ec5e961f1a7b32d` and gates the journal failure
classification, interrupted-page signal and activity retry behind
`batch-journal`. Keep the explicit feature selection in the manual
`worker-transient-journal.yml` workflow. The manifests, lockfile, default
registration, admission guard and supervisor are unchanged. The temporary
push workflow is removed from the final tree.

[Focused Actions 53079735842](https://github.com/auenkr/temporal-rs/actions/runs/53079735842)
passed 19/19 jobs on attempt one at `69aee006451a06e7c62a28689d84e605b7ffe1af`.
Formatting and locked all-target Worker Clippy with warnings denied passed
for default, ECS alone, journal alone and both. Runtime fixtures enabled both
features with pinned Go `6f1263af4e13f70502187053004d4680d582e043`.

* All six ECS groups passed including planned cutover and private supervision.
* Both stable handoffs reported 11/11 after checkpoints four and eight.
  New IDs lacked an admission fence and reused IDs had closed originals.
  All four refusals retained four saved, four visible, zero replacements and
  two exclusions. The paced Go-source case passed without a rerun.
* Disabled and clean controls reported 11/11. Missing intent and foreign
  winner each reported ten successes and one failure. Offline access blocked
  dispatch.
* The six [transient cases](worker-transient-journal.md) covered one refused
  reconnect or 51. Each extended case recovered page five on activity attempt
  three. Both intent and confirmation outages retained eleven Worker dispatches
  and zero failures. Competing winners retained ten Worker dispatches and one
  failure. Every case had eleven effects and two exclusions.

These isolated jobs test coexistence in combined builds. They do not certify
arbitrary concurrent crashes, uninterrupted page saves or automatic failover.
