# Scoped retention through Worker construction

The server previously rejected verification for every History inventory.
The explicit worker-batch entry point build_with_retention takes the expected
global namespace and a caller-supplied Admin client. It uses the same builder
as build and build_with_restore. Neither existing entry point supplies Admin.
There is no new CLI or environment activation.

The namespace must exactly match the selected isolated evals- namespace.
The scanner opt-in, History scanner enablement and verification must all be
on. The separate loopback inventory, SQL attribute restrictions, positive QPS
and shard checks still apply. PersistentBranches::configured checks verification
again after opening SQL and pairs the server registry with the supplied Admin.
The resolved namespace name must match the scope before Admin deletion.
The caller remains responsible for restricting Admin to disposable seed runs.
The namespace check covers retention only. Existing orphan cleanup still
requires an isolated inventory and a missing History state.

[Actions 52603752618](https://github.com/auenkr/temporal-rs/actions/runs/52603752618/job/162776074296)
at f7321bbf8 compiled the server with worker-batch. Both history_inventory_tests
passed, including all eight switch combinations with absent, matching and
mismatching scope. The existing persisted PostgreSQL fixture passed with
pinned Go History and Admin. The registry miss preserved the old execution,
the second pass deleted only 01a2c372-f5e0-754b-8992-1005bc9c09fb through Admin,
and the third removed its old inventory row. The young branch, running
same-ID successor and recent closed control survived all three passes.

The job then failed on Worker import ordering and line wrapping.
[Formatting 52605432802](https://github.com/auenkr/temporal-rs/actions/runs/52605432802)
passed on the corrected files at 41174dae4. The live poller uses the shared
dependency binder with instrumented clients. This verifies the guard and
binding separately. Launching a full server via build_with_retention and
exercising a second real namespace in the inventory remain untested.
