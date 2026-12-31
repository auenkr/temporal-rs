# Legacy deployment drainage and capacity during Worker takeover

[Focused Actions 53003833857](https://github.com/auenkr/temporal-rs/actions/runs/53003833857)
passed at 99f817d64d8d9a3e763b58f50a48b6939764c014 against Go
6f1263af4e13f70502187053004d4680d582e043. Select `legacy_switch=drainage`
in deployment-provider.yml with other defaults. Both jobs compare Go to Go
and Go to Rust with real three-minute timers, visibility counts and Matching.
The namespace alone has capacity three. Shared polling stays off and the
default remains 100.

Go starts on revision one. Register current directly on both shared queues
without a current poller. Pin an execution to that version on provider-a.
[Initial setup 53002373013](https://github.com/auenkr/temporal-rs/actions/runs/53002373013)
showed that Go rejects an unregistered queue even with a pinned override.
Use the serial acknowledgement gate during reassignment to next so the
[buffered closure race](worker-deployment-legacy-equal-acks.md) stays separate.
The first visibility check with one running pin keeps the former current draining.

- [Capacity denial](https://github.com/auenkr/temporal-rs/actions/runs/53003833857/artifacts/18346373130)
  replaces the Worker before registration at capacity. The open revision-one
  parent attempts only provider.current and receives errVersionIsDraining.
  The failed update continues the workflows into revision two. After pin
  termination the replacement handles the zero-count refresh on revision two.
- [Refresh takeover](https://github.com/auenkr/temporal-rs/actions/runs/53003833857/artifacts/18346827578)
  lets Go handle the denial, then replaces the Worker during the revision-one
  refresh timer. The replacement reports Drained without incrementing the
  version-data revision. Rust PID 32032 resumed d3a736c5-a028-4990-a2c1-f22bc1ad4fd7.
  The next continuation selects revision two.

In both cases the next registration evicts the drained version and registers
after-drain. The parent and both shared queues retain next as current and
build ramping at 25%. The two delete attempts target only the former current
with no drainage bypass. Each case requires exactly one typed activity denial,
two checks and no failed workflow tasks. Both replayers accepted eight closed
parent and version histories per owner per job, 32 total. Runner formatting
patches were empty.

The scoped Rust changes cover existing non-compute revision-one deployments
at capacity, draining rejection and refresh. Successful removal here runs
after continuation to revision two. This does not qualify deletion of an
already-drained revision-one version, fresh legacy startup or compute controllers.
