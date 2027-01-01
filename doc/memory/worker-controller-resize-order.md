# Registration can overtake a timer resize

[Focused Actions 53042540652](https://github.com/auenkr/temporal-rs/actions/runs/53042540652)
passed on 6c8e49f778a4b45c76d180bf6ac194fa102e97a0 from d44d46526.
Select only resize_order in deployment-provision-live.yml. The paired jobs
use Go 6f1263af4e13f70502187053004d4680d582e043 and the scoped Rust
controller on the private switch queue. Both ran the same build.

- [Go to Rust](https://github.com/auenkr/temporal-rs/actions/runs/53042540652/artifacts/18362710922)
  ran 93165c9a-c2f8-4979-9f39-a6b3f2a3fc33.
- [Rust to Go](https://github.com/auenkr/temporal-rs/actions/runs/53042540652/artifacts/18362850658)
  ran ae8f74c7-bc91-4880-8447-2ea8af538448.

The [probe](../../evals/worker/testdata/controller_resize_test.go) used the
controller's normal update handler to lower the maximum to two. No external
writer changed capacity. Each history contained one PullStats and one
UpdateWorkerSetSize. Both replay engines accepted both captured histories.

| Event | Observation in both directions |
| --- | --- |
| 25 | Timer resize scheduled. The fake provider applied 1 → 3 and withheld its reply. |
| 36 | The scaler.details update scheduled InvokeWorkersToRegisterTaskQueues. |
| 38 | Registration completed after applying 3 → 2. The update returned while resize attempt one was still STARTED on the original Worker. |
| 52 | After process replacement and a start-to-close timeout, the opposite Worker started attempt two of activity 25. |
| 53 | The fixture rejected the stale request with StaleResize. Capacity remained two. |

The stats callback waits for its resize before rearming the next poll.
The update lock serializes update handlers but does not cover that timer
callback. A single controller can therefore produce a stale retry through
registration even without overlapping polls. The final two depends on the
fixture's capacity check. It is not a production guarantee. The separate
[absolute-write control](worker-controller-stale-resize.md) showed how an
unconditional retry can overwrite newer state. A read alone cannot prevent
a concurrent write between check and commit. Ordering all writes or enforcing
versions at the provider would require a coordinated contract change.

This tests workflow ordering with simulated registration and resize effects.
No provider access, production behavior, shared polling or defaults changed.
