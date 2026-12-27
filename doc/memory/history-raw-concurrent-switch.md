# Concurrent raw History cursors at the fork boundary

Base `wip/m2-id-reuse` at `aff08d2d325170d1c8efe7a861982754fbf4d5b6`. M2 can cherry-pick `61d506aa5d5876b5c990eb25b9855d0015f38cb5` for the eval alone; `d91d293a1` only enables the isolated branch trigger. No Rust change indicated.

Previously the branch changed once before takeover, then each reader drained serially. The new checkpoint keeps four direct streams live: V1 and V2 from the previous owner and V1 and V2 issued on the opposite branch by the replacement. They advance concurrently through shared event 3, retain their own continuation immediately before divergent node 4, wait for a committed branch flip, then drain concurrently with a restore. Each stream checks original version histories, resolved bounds, execution identity, cursor progress, exact persisted node bytes, contiguous events through 5 and terminal exhaustion. No retry was added.

[Actions 52114667898, job 161145399113](https://github.com/auenkr/temporal-rs/actions/runs/52114667898/job/161145399113) passed at `d91d293a1193bb06058a30859dc437b487fbc53f`. Pinned Go control logged 0→1 and 1→0; mixed logged 0→1 on Rust then 1→0 on Go with Go peers. Four terminal streams per checkpoint, 16 total. One iteration per database. No wrong-branch bytes or missing events observed.

The disposable PostgreSQL fixture swaps the current index between two existing branches, not a live replication conflict or branch deletion. The barrier guarantees a committed change between pages; scheduling does not guarantee the restore commits inside any specific RPC. This is a direct History regression, not an Admin concurrency or load test.
