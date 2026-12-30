# Changed capacity during resize recovery

Use the net change after `f6893e219` on `wip/dec30-resize-drift`. Select only `resize_drift` in the manual deployment-provision-live workflow. The [unchanged-capacity control](worker-deployment-resize-interrupt.md) stays available separately.

[Actions 52652146906](https://github.com/auenkr/temporal-rs/actions/runs/52652146906) passed at `44547c125` against Go `6f1263af4e13f70502187053004d4680d582e043`. Both jobs used the private Rust bootstrap. The [control](https://github.com/auenkr/temporal-rs/actions/runs/52652146906/job/162939768408) used pinned Go for both resize attempts and their retries ([artifact 18199609869](https://github.com/auenkr/temporal-rs/actions/runs/52652146906/artifacts/18199609869)). The [mixed job](https://github.com/auenkr/temporal-rs/actions/runs/52652146906/job/162939768939) switched workers after each first attempt ([artifact 18200024665](https://github.com/auenkr/temporal-rs/actions/runs/52652146906/artifacts/18200024665)).

| Mixed workers | First effect | Injected observed count | Persisted target | Mixed run |
| --- | --- | --- | --- | --- |
| Go → Rust | 1 → 3 | 4 | 3 | ed8a5d1c-1bb9-4a7a-a8ac-314f815c47ab |
| Rust → Go | 4 → 2 | 1 | 2 | 6696e40e-dccb-43ef-b9d6-71be03299b39 |

After the provider applied each resize but before acknowledgement, the driver killed the worker and changed the capacity file. Activity 25 retried in each run after the original 120-second start-to-close timeout. The simulated provider checked the original activity ID and receipt, rejected the changed count with StaleResize and left capacity and receipt contents, inode and modification time intact. Each job recorded two stale markers and zero reconciliation markers.

Rust now follows pinned Go by retaining the planned count and publishing failed validation for a resize application error while keeping the controller running. Both histories showed failed then successful validation signal initiation. The private fixture has no receiving version workflow. Periodic spec validation can succeed while capacity still differs. Both final Go readers saw two desired and one observed. The next decision used the prior plan of three even though four were observed.

Each job passed eleven sizing cases with bounds one through four, and both SDKs replayed all three closed histories in each job. The stale-write policy belongs to the simulated file provider. These checks establish neither external provider safety nor automatic drift repair. No stock registration or activation guard changed.
