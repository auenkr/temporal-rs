# Default, DLQ and migration registration checks

Apply the net wip/dec29-global-registration delta over 34a905d68. The parent-only harness stays separate. Existing Rust bindings already provided the dedicated handlers and default compatibility copies. The missing dependency was checking the assembled registries before any polling or scanner startup RPC. Global now checks them after parent registration validation on every queue group construction. Rust activation, eligibility and namespace selectors are unchanged.

[Actions 52548216031](https://github.com/auenkr/temporal-rs/actions/runs/52548216031) passed on b1757365442a7df52391e2353674ec743a6e2408 against Go 6f1263af4e13f70502187053004d4680d582e043. [Artifact 18155938652](https://github.com/auenkr/temporal-rs/actions/runs/52548216031/artifacts/18155938652) retains both sorted manifests, pin, revision, tests and formatting. The workflow returned to manual dispatch.

The fixture gives the pinned Go workerManager the actual DLQ, classic and sharded registration methods with inert dependencies and a recording SDK factory. It reflects exported activity methods and records explicit aliases. Go's local-only sharded workflow worker registers the same 15 activities as its separate activity worker. The comparison counts that set once, matching Rust's shared registry with separate poll kinds. No SDK worker polls and no provider runs.

| Queue | Workflows | Activities |
|---|---:|---:|
| Default | 7 | 31 |
| DLQ | 0 | 3 |
| Classic migration | 0 | 13 |
| Sharded migration | 3 | 15 |

All 72 queue, kind and name rows matched byte for byte. The default contains the DLQ workflow, six classic workflows and copies of all 31 dedicated activities. The validator allows unrelated default providers and reserves these names across queues. Dedicated sets must match exactly. With migration disabled both migration queues must be absent. Count, list and combined read modes require just their selected activity pairs on the default and corresponding dedicated queues, with no migration workflows.

Nine Rust tests passed. Negative controls removed, emptied and duplicated queues, aliased a dedicated registry, registered a workflow name as an activity, dropped read compatibility copies and injected a replication activity into read-only mode. Existing parent, placement, provider and shared namespace controls also passed.

This checks final names and task kinds. It cannot detect replacement of a callback under an identical key or prove the callback's implementation. Full migration used offline providers. Production mutation and replication providers, other default queue components, live dispatch and whole-service startup failure propagation remain outside this evidence. No stock Rust polling was enabled.
