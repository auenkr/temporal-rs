# Namespace peer delivery on the December 29 combined base

The base `b3834b9249ad59cf534f377427ba26c92755c3d0` descends from `829fde410`. It still rejected peer lists. Branch `wip/dec29-47e84f` applies runtime `2f21b13d8`, comparisons `c85a181cc` and historical notes `d1a7520bf` from `4e96d9ab9`, `fc1c39ad2` and `7f22662bb` respectively. Use the net branch diff once. Earlier pick instructions refer to older bases. The combined native stream and crash fixture changes remain intact.

[Actions 52444977205](https://github.com/auenkr/temporal-rs/actions/runs/52444977205) passed at `4e608a549ee5ef4225e959facb83e4f34a81b963`. This revision only adds the temporary branch trigger and matrix to the integrated code. The final commit restores manual dispatch and adds this note.

| History replacement | Lost replies | Job | Artifact |
| --- | --- | --- | --- |
| Go to Rust | standby | 162236945787 | 18113501986 |
| Go to Rust | both | 162236945986 | 18112837745 |
| Rust to Go | standby | 162236946051 | 18112864198 |
| Rust to Go | both | 162236945517 | 18112942260 |

Each job used two pinned Go Admin receivers on loopback and three disposable databases. History crashed with one physical timer and one or two durable backoffs. Both successors resumed the unresolved peers before trigger replay. Each second attempt retained its business and run IDs and returned Duplicate. The healthy sibling stayed unchanged in single-loss cases. All four jobs verified matching and mismatched shadow payloads without writes, creation, update, stale delivery and stable replay. Per-namespace counters recorded one insert and one update per database. History and server formatting checks passed.

The dual case uses distinct deadlines one second apart. Equal deadlines, Rust receivers, repeated failures and terminal exhaustion remain unverified. No live clusters or service startup defaults were changed.
