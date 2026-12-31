# Direct deletion of a drained revision-one version

[Focused Actions 53007583012](https://github.com/auenkr/temporal-rs/actions/runs/53007583012)
passed on 727502335f9452d2e4190d121cfd6fa40767e75c against Go
6f1263af4e13f70502187053004d4680d582e043. Select `legacy_switch=drained-delete`
in deployment-provider.yml with other defaults. [Artifact 18348014674](https://github.com/auenkr/temporal-rs/actions/runs/53007583012/artifacts/18348014674)
includes the histories, replay log and formatting patch applied in 26f5eea60.

Extend the [legacy drainage fixture](worker-deployment-legacy-drainage.md)
through both real visibility checks on Go. A pin first blocks capacity
eviction. After release, wait for the parent and former current version
to carry Drained into new revision-one start inputs. Only then restore
the revision-two getter and replace the Worker with Go or Rust.

Both replacements rejected direct DeleteVersion updates for provider.next
(current) and provider.build (25% ramp) without changing parent state or
rotating either run. Deleting provider.current as legacy-operator used one
DeleteWorkerDeploymentVersion activity with asynchronous propagation and
no drainage bypass. The old version checked pollers, called controller
deletion, forgot both shared queues and checked propagation. All deletion
activities ran on the replacement's first attempt. The version completed
on revision one. The parent continued directly to revision two with the
operator identity and two active builds. Matching retained both routes.

Rust PID 32920 handled parent 1ac75094-54c7-4e23-8145-d1092be90596 and
version f871b14f-8dc5-483b-b264-5bb2fd9f1906. Go PID 28761 handled parent
7d6184ae-7613-41f7-9adb-7fbd32d00e9d and version fae7eeb0-2ea2-4283-962e-7a8b51790eb9.
Both replayers accepted all 16 closed histories.

This qualifies scoped non-compute workflows using the parent update. Public
Frontend deletion, skip-drainage overrides and active compute controllers
were outside this case. Capacity stays at 100 by default, with three only
in the test namespace. Shared deployment polling stays disabled.
