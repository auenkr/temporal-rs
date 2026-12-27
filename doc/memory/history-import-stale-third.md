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
cleanup. Separate selector in the existing four-pair matrix; results pending.
