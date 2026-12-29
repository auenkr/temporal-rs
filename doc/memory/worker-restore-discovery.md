# Restore targets registered after Worker startup

The [combined discovery and metrics comparison](https://github.com/auenkr/temporal-rs/actions/runs/52582706727/job/162703490120) passed both Go and Rust discovery paths. Disposable revision `f229e45ee` differs from `5647aaabf` only in the trigger and discovery selection. The manual workflow was restored afterward. [Artifact 18171259325](https://github.com/auenkr/temporal-rs/actions/runs/52582706727/artifacts/18171259325) contains the lifecycle results.

Capture shared metrics alongside dynamic configuration before moving the factory into the target registry. Clone both handles per provider so late and pinned targets follow the same construction path. The [observability comparison](worker-restore-observability.md) covers counter parity separately.

Manual workflow `worker-restore-live.yml`, path `discovery`. [Actions run 52580622044](https://github.com/auenkr/temporal-rs/actions/runs/52580622044/job/162696321703) passed on 65ab1895cf154d32aab2cf43a72b7ae61fee1f61 with artifact `restore-live` 18169458048. The final branch retains runner formatting and removes the temporary push trigger and formatter writes.

The disposable build opts into `build_discovering` with two exact names. Existing targets bind immediately. A missing name can bind once to an eligible UUID returned by the registry on a job lookup. Bindings last for the Worker process. The eager constructor still rejects missing targets. Stock startup still supplies no restore provider.

Each arm used fresh PostgreSQL. Matching reported workflow and activity pollers for the expected process while Admin still returned NotFound for the second target. The fixture then registered it without restarting the Worker. The pinned Go fixture resolves the late name for its page barrier independently of the activity's job lookup.

Both Go (PID 20984) and Rust (PID 21282) stopped a missing UUID and both crossed restore IDs with nonretryable NamespaceRestoreStopped. Rust also rejected an existing excluded namespace with InvalidArgument before and after binding. Both arms held simultaneous SQL checkpoints at 1/3 and 2/5 with 170-byte tokens, finished the second with five processed while the first checkpoint stayed unchanged, then finished the first with three and drained both rows.

This tests scoped copies of Operator jobs in the control namespace. It leaves stock system polling disabled. It does not exercise deletion and recreation, competing first bindings for one name, or persistence of bindings across restart.

Standalone base b4d3a0548. When combining with metrics pick 7aacd77ea, capture `let metrics = shared.metrics.clone();` beside the dynamic config capture in restore_visibility.rs and pass `metrics.clone()` after `config.clone()` in the provider factory.
