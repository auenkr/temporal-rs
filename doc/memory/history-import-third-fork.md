# Three staged forks across sequential owners

Based on `d64523b3d` (verified sibling import). No matching staged third
fork found in the existing import suite. Use the same four owner pairs and
pinned Go peers. After replaying the two root siblings, replace event 5
at v31 on the inactive v11 branch. Go's highest common event rule selects
v11 at event 4 over v21 and the root at event 3. Require root [1,4) and
v11 [4,5) as the new physical ancestry, with all earlier tokens unchanged.

Restart on the opposite owner for no-op replay and commit, then restart
again for cold reads of all four branches. Require eight physical nodes,
zero then one execution, exact raw batches and SQL 6/31/31. The candidate
raises the staged limit from three histories to four without relaxing
parent checks or changing published imports.

Actions `52160783992` at `719dd6891` passed Go→Go `161292962146`,
Go→Rust `161292962420`, Rust→Rust `161292962487`, and Rust→Go
`161292962678`. Each job requires the third-fork cold marker exactly once.
This verifies sequential ownership, not concurrent publication or more
than three forks.

On `d64523b3d` or equivalent, pick `78313a4e1` (fixture, workflow, note)
and `719dd6891` (shared bound). Sibling lease fixture `49bfed960` edits
the same workflow invocation and commit block. Keep `SIBLING_LEASE_IMPORT`
only on the seven-node sibling invocation, retaining its race and cold
markers. Keep `THIRD_FORK_IMPORT` on its separate eight-node invocation;
stage and replay before clearing batches, then use the ordinary commit
path. Do not duplicate the shared sibling base or lease fix `6021e92f5`.
The combined lease and third-fork tree was not tested in this run.
