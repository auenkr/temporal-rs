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
parent checks or changing published imports. Actions results pending.
