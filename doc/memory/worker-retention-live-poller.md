# History retention through a live scoped poller

[Run 52597406520](https://github.com/auenkr/temporal-rs/actions/runs/52597406520/job/162754213929)
passed at af9ade482 above a03f6cb61. Select poller=true and history=go
in worker-history-retention-live.yml to repeat it. The original direct
client mode remains the default. Run 52595962186 failed during setup before
seeding because the standalone SQL tool defaulted to MySQL. The workflow
now specifies postgres12 for the inventory schema too.

Three fresh Rust pollers served the History scanner queue in one evals-
namespace using the [explicit composition](worker-history-retention-composition.md).
Go Frontend, Admin, History and Matching were pinned to 6f1263af4. All
databases ran on disposable Actions PostgreSQL 17.5. The test supplied an
independent branch inventory. Its client forwarded live History reads and
aged only the target's returned database timestamp to 27 hours in memory.
The real namespace retention was 24 hours and the injected buffer two hours.
Admin forwarding was restricted to the exact seeded namespace, workflow,
run and archetype. No production startup or retention guard changed.

1. Run 01a2c34f-6c5f-7442-904c-bf90b9180c53 used a real registry backed
   by the inventory database with no matching namespace. All three History
   reads succeeded. Registry read-through returned NamespaceNotFound.
   The target execution, inventory tree and node remained present.
2. Run 01a2c34f-6d1a-7e14-8bd4-0a21cfd8dcc4 resolved the namespace from
   primary SQL. Admin deleted target 01a2c34f-6be2-7391-ae38-0b6434c5038a
   without warnings. Its primary execution, history and visibility were
   absent. The separate inventory tree and node both remained.
3. Run 01a2c34f-6dd0-70ba-95c2-2fc06ae2f9da saw the missing execution in
   History. Only then did the scanner remove that inventory tree and node.
   There was no further Admin deletion.

Each pass checked workflow and activity identities, one first-attempt
activity completion and three successful inspections with no skips or
errors. The running same-ID successor and recent terminated control kept
their SQL rows, inventory branches and identical database mutable-state
protobufs. This distinguishes a registry miss after successful describe
from missing History state. It covers neither wall-clock expiry nor a
concurrent namespace deletion. Rust History was not exercised in this run.

## Rust History and Rust Admin together

[Actions 52599091154](https://github.com/auenkr/temporal-rs/actions/runs/52599091154/job/162760020171)
passed at eac39cd20 above 5b06a4b08. Select poller=true, history=rust
and frontend=rust. The existing Go result above was reused. The harness
verified executable paths, single-service arguments and unchanged PIDs
before seeding and after every pass. Rust Frontend PID 20476 owned the sole
listener on port 7233 serving Admin. Rust History PID 20475 owned 7234.
Matching and the cluster Worker stayed on pinned Go.

* ada22196-b247-4d88-b01b-19a9058c84e4 saw all three states in History.
  A registry miss left the target execution and inventory tree/node intact.
* 8b510c46-3670-49a3-a9cd-3aa518fc18d3 resolved the real namespace.
  Rust Admin returned no warnings for 42cd763e-51ae-439b-bf59-87727b4244fd.
  The primary execution, history and visibility cleared, while inventory
  still had one tree and one node.
* 06207254-ccdb-4550-9ca7-4efdad851af8 observed the missing target in
  Rust History. Only this pass removed the inventory tree and node.

The same-ID running successor 377c59dc-d069-4f2c-b7d9-a1a43f385900 and
recent closed control 64a53474-4864-434c-a5e5-72239668f399 kept all five
SQL indicators, inventory rows and equal database mutable-state protobufs.
Each scanner activity ran once on its expected poller. The test aged only
the returned target timestamp in memory. This run covers a static Rust
pair on disposable PostgreSQL. It did not replace either service mid-scan
or change stock activation.
