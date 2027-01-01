# Absolute worker set resize after a lost provider reply

[Focused Actions 53039275256](https://github.com/auenkr/temporal-rs/actions/runs/53039275256)
passed at b49a252717cee4dc452ecd7eb750351f86380cb2 from 435d4e4d9.
Dispatch deployment-provider.yml with controller_lifecycle=validation and
public_delete=false. [Artifact 18361755076](https://github.com/auenkr/temporal-rs/actions/runs/53039275256/artifacts/18361755076)
includes rust-go/resize.tsv, resize.pb, provider.log, launch-replay.log
and runner formatting.

Go 6f1263af4e13f70502187053004d4680d582e043 pins auto-scaled-workers
782664acf475. Its ComputeProvider interface exposes validation, invocation,
launch strategy and absolute UpdateWorkerSetSize. It has no operation for
looking up a launch receipt. The earlier provision fixture simulated resize
with local files. The isolated cleanup controller queue lacked a resize
activity against an independently observed provider.

The [Go fixture](../../evals/worker/testdata/deployment_resize_test.go)
registers a disposable eval-set implementation under the pinned
Activities.UpdateWorkerSetSize. The [Rust fixture](../../rust/evals/controller_live_launch.rs)
checks workflow, queue, service, provider and size before contacting the
loopback provider. Each changed desired count is atomically replaced and
the provider drops the reply. Both implementations returned retryable
UpdateWorkerSetSizeFailed with message "ambiguous resize". The observer
queried actual desired state before replacing each Worker.

- Rust applied 7. Go retried 7 without a second change.
- Go applied 2. Rust PID 25128 retried 2 without a second change.
- The final read returned 2. History confirmed both second-attempt owners
  and failure types. Go replayed the resize workflow. Both SDKs also
  replayed the three existing launch histories.

Four writes caused two changes. These are ordered absolute assignments,
with no intervening competing writer. A stale retry could still overwrite
a newer plan. The observer's status query is fixture-only. Asynchronous
launch delivery remains ambiguous without a provider receipt or consumer
deduplication. No production registration, shared polling or default changes.
No AWS access or provisioning occurred.
