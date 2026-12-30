# Resize recovery after losing the provider reply

Use the net delta after `765b9dd95` on `wip/dec30-resize-interrupt`. Select resize_interrupt alone in the manual deployment-provision-live workflow. The [uninterrupted resize control](worker-deployment-controller-resize.md) remains selectable. Changes are confined to the private fixture and focused workflow.

[Actions 52641523823, job 162904262818](https://github.com/auenkr/temporal-rs/actions/runs/52641523823/job/162904262818) passed at `60ed99102` with [artifact 18198701859](https://github.com/auenkr/temporal-rs/actions/runs/52641523823/artifacts/18198701859). Go was pinned to 6f1263af4e13f70502187053004d4680d582e043. The artifact includes three histories, resize-bounds.json, capacity and two sets of resize, pending and reconciled records. In that log the persisted desired lines name the initial worker. Use the verified reconciliation lines for the retry owner. The final commit corrects these labels, applies runner formatting and restores manual dispatch.

| First attempt | Replacement | Run | Capacity |
| --- | --- | --- | --- |
| Go | Rust | 2ac70ca7-0fc7-4afd-adf4-87404f40f011 | 1 → 3 |
| Rust | Go | 15d13574-4037-4949-8394-5b5b8a6f6095 | 3 → 2 |

The private provider applied the requested count and withheld its response. Before killing the process, the driver checked the planned count, read the capacity file and confirmed that History still showed one started resize on attempt one with the expected identity. Each replacement completed activity 25 on attempt two in the original run after a two-minute start-to-close timeout. Activity IDs are run-scoped. The retry checked its ID, original receipt and current capacity before recording reconciliation. Neither the capacity file nor the effect receipt changed inode or modification time. The scaling state was unchanged by reconciliation. A final Go reader recovered two workers.

All eleven pinned sizing cases passed. Both replay engines accepted all three closed histories. The first Go poll used a 40-second next interval so that after the two-minute resize delay the next stats deadline preceded the fresh validation timer. The activity timeout and attempt limit stayed unchanged.

This covers successful provider reconciliation after a worker process dies in a disposable Actions environment. The provider uses local files and one resize per run. It does not establish production idempotency, host crash durability, divergent-capacity repair or real provisioning. No external provider, stock registration or startup guard changed.
