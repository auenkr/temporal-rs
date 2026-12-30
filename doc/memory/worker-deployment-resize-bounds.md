# Registration after capacity bounds change

Changing scaler details triggered validation and one simulated registration write before the next stats poll. A new plan was needed only when the old plan was outside the new bounds. Widening the range still corrected drift with the same plan. This complements the [steady demand test](worker-deployment-resize-recovery.md), where periodic validation alone left drift intact.

Select only `resize_bounds` in the manual deployment-provision-live workflow. Use the net delta after `0afc31904` on `wip/dec30-resize-bounds`. [Actions 52661715318](https://github.com/auenkr/temporal-rs/actions/runs/52661715318) passed at `ec68c96ff` against Go `6f1263af4e13f70502187053004d4680d582e043`. The [control](https://github.com/auenkr/temporal-rs/actions/runs/52661715318/job/162971419107) used pinned Go TaskQueueRegistrationActions and applied its single resize action to a runner file ([artifact 18204493821](https://github.com/auenkr/temporal-rs/actions/runs/52661715318/artifacts/18204493821)). The [mixed job](https://github.com/auenkr/temporal-rs/actions/runs/52661715318/job/162971418819) ran the three updates on successive Rust workers between Go workers ([artifact 18204329496](https://github.com/auenkr/temporal-rs/actions/runs/52661715318/artifacts/18204329496)). Both jobs used the Rust bootstrap.

| New minimum–maximum | Stored plan before → after | Observed before → after | Registration writes |
| --- | --- | --- | --- |
| 3–4 | 2 → 3 | 1 → 3 | 1 |
| 1–2 | 3 → 2 | 4 → 2 | 1 |
| 1–4 | 2 → 2 | 4 → 2 | 1 |

The first mismatch came from the rejected stale retry. The driver injected four observed workers before each later update. Each scaler.details payload set initial_count to the minimum for a valid configuration. The stored count took precedence. The final widening kept initial_count and minimum at one. A fresh validation timestamp, successful status, persisted payload, exclusive effect receipt and continued state were checked on each replacement. The poll counter stayed at two. History required only ValidateSpec and InvokeWorkersToRegisterTaskQueues on each bounds run. Both SDKs replayed all six closed histories per job. The final Go reader saw two desired and two observed.

This private registration fixture accepts three test configurations. It preserves the poll counter for instrumentation. The unconfigured bootstrap and drift preparation use the earlier synthetic registration path. The comparison covers spec updates before polling resumes. Rust rejects subsequent stats requests for these configured groups. No live provider, public update route, production startup or ongoing scaling with dynamic bounds was tested.
