# Resuming from a pre-third-fork token

Base `6a887d725`. Unlike stale DB-record tests, no execution exists yet.
Save the v21 sibling token before v31, stage v31, restart the other owner
and prove current-token replay is a no-op. Submit the identical v31 batch
with the saved v21 token. The pinned Go importer selects branches from
the supplied state; the hypothesis is a new physical fork, not a replay.

Require identical logical histories except the last branch token, identical
ancestry, and node 5 on both distinct fork IDs joined to history_tree before
commit and after cold reads. Restart for no-op replay and commit of the
replacement, then restart for exact reads of all four published branches,
nine nodes and SQL 6/31/31. This does not race commits or test eventual
cleanup.

Actions `52164182434` at `8fbf1d322` passed Go→Go `161303848893`,
Go→Rust `161303848563`, Rust→Rust `161303848959`, and Rust→Go
`161303849032`. All four confirmed that the earlier token created a new
physical branch. Replaying the replacement token did not add nodes. The
cold current branch was the replacement, while both event-5 rows remained
durable. No Rust change was needed.

Pick `8fbf1d322` after the three-fork fixture and shared bound. In a combined
sibling fixture, keep `STALE_THIRD_IMPORT` on its own third-fork invocation
without `SIBLING_LEASE_IMPORT`. Run the stale continuation before clearing
batches, then take the ordinary commit path. Retain the seven-node lease
race and eight-node third-fork controls separately. This run did not test
the merged lease fixture.

## M2 integrated verification

[Actions 52331344552](https://github.com/auenkr/temporal-rs/actions/runs/52331344552) at ae2313789 passed Go→Go (161850962430), Go→Rust (161850962984), Rust→Go (161850962938) and Rust→Rust (161850962860), including formatting. Each pair ran three independent cases on the combined implementation. The seven-node sibling lease race produced one successful publication and one AlreadyExists. The ordinary third fork used eight nodes. Reusing the pre-third token created a fifth physical branch with nine nodes while publishing four histories. The replacement replay applied no events. Both event-5 rows survived publication and cold reads. This checks sequential stale continuation separately from concurrent sibling publication.
