# Activity cancellation: generation versus dispatch

Pinned Go 6f1263af checks system.enableCancelActivityWorkerCommand by
namespace in GenerateWorkerCommandsTasks and GenerateActivityCancelCommandsForClose.
Rust already checked at dispatch and in mutable state, but the server's
Settings constructor inherited true instead of reading the namespace key.
The isolated fix wires the existing key into the existing generation guards.
M2 c25f5ba0 edits readiness lower in the same file; retain both hunks.

On base 027c447c the scoped Actions job overlays the existing raw worker
fixture. Pinned Go runs first; then only History changes on a fresh database.
Within each process two named namespaces exercise opposite flag values.
An AFTER INSERT trigger captures committed category 7 history_immediate_tasks
before outbound cleanup. For explicit request and workflow completion with a
started activity, require the corresponding history event in both modes and
zero disabled / one enabled WorkerCommands task. Check destination, identity,
positive task ID and exact polled token. Compare four normalized observations.
This measures task generation, not receipt, retries, live flag reload or
standby behavior.

Run 52067993491 job 160996004432 failed at compilation before either lane.
The exported SetupNamespace takes three arguments; only its private helper
accepts the worker toggle. Use the exported wrapper; the SDK worker polls a
different queue from each raw UUID queue. Assertions and Rust are unchanged.

Coordinator confirmed Actions 52068822448 passed on the corrected fixture
b5c6553352dccd12dfe17f96933bb02801d722e0. Both History owners passed the
four generation cells. Production-only pick for M2: 4f5a9c94ec8081075e39a4efa4b3f3ff17eb22e4
on t3/history-cancel-production, extracted from 584a7071 on the same base.
The extracted commit was not separately run. For the full fixture use
584a7071 then b5c65533 instead of also picking the production-only commit.
