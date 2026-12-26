# Admin GetShard across Frontend swaps

On d8e46635, global 51919294091 job 160522490176 failed in the single-cluster swap before global replication. Artifact 17902801963 retains the logs. Rust returned stolen_since_renew 1 and the subsequent Go read returned 0 for shard 1, range 1 and the same owner ending 03bffedfb05c. No retry of this job.

Go History GetShard reads persistence. In service/history/shard/context_impl.go, acquisition increments the counter and an update clears it. The first persisted update depends on queue progress and throttling. Both Admin handlers forward History's ShardInfo.

Run namespace-smoke.yml with shard_control=true alone on fresh storage. On c0a4ab9d, run 51924380441 job 160538878330 observed the same Go Frontend at 09:01:00 UTC returning 1 and at 09:01:22 returning 0, with range 1 and owner ending 7fb865c5f04e unchanged. Both Go and Rust matched the complete fixed History protobuf including update timestamp 1798275682.492475124. Changing the counter, owner or range separately failed comparison as required.

The ordinary swap waits up to 90 seconds for direct History to persist the post-acquisition state. It requires stable ownership, validates each complete Admin response against History once and retains the original cross-swap comparison including the counter. Only update time and queue states are excluded across swaps as before. Invalid shard requests remain in the comparison. This precondition applies to the fresh single-cluster fixture only. No service changes.
