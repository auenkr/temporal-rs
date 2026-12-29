# SDK retry dispatch after History replacement

[Run 52549414875](https://github.com/auenkr/temporal-rs/actions/runs/52549414875)
at c7f0467126c06a8dddf2fd6d6e96460d9c4c72e6 failed the timing contract.
Read summary.txt alongside clocks.json and dispatch.txt in sdk-retry-clock-{none,swap,same}.
Join on run, shard, scheduled event (5 failure, 6 timeout, 7 exhaustion),
clock, stamp and poll request. Callback progress does not certify timing.

| Job | History | Attempt 2 clocks in event order | Start relative to SQL deadline |
| --- | --- | --- | --- |
| 162587522771 | uninterrupted Go and Rust | six fresh retry timers | +3.17 to +11.06 ms |
| 162587522786 | Go to Rust | 1048593–1048595 shard 3 | −33.981 to −37.980 s |
| 162587522786 | Rust to Go | 1048603–1048605 shard 4 | −34.509 to −38.473 s |
| 162587522107 | Go to Go | 1048604–1048606 shard 4 | −35.483 to −38.509 s |
| 162587522107 | Rust to Rust | 1048592–1048594 shard 2 | −34.983 to −38.978 s |

All twelve early starts reused the original transfer clock and stamp zero.
The successor History (05) re-dispatched after the initial start. Matching
saw additional ingress before the second poll. For Go to Rust, counts
before poll one / between start one and poll two were 2/1, 3/3, 1/3.
Rust to Go had 2/1, 3/3, 2/3. Forwarding can multiply adds.
History redelivery is established independently of backlog. The accepted
request cannot identify which physical copy won. Neither language change
nor premature timer firing is needed to explain the observed early starts.

## Remediation constraints

See source audit 6a5f41e07. Test system.enableActivityRetryStampIncrement
on both owners before the first failure. The retry writer must persist the
new stamp and a corresponding timer together. Existing rows gain no protection
from a reader-only change. Verify a stale transfer is skipped and stale
Matching work is discarded (Go matching_engine.go and Rust dispatch.rs),
then require a fresh timer start at or after SQL due, exhaustion and timeout
progress. Check pause, resume, reset, same-attempt regeneration, replication
ordering and old task tokens before changing defaults.

Filtering transfer alone leaves prior Matching copies eligible. Discarding
all future-dated deliveries at start can lose the only useful delivery on
clock skew or regeneration if the timer was already consumed. Require a
durable replacement before acknowledging obsolete work. Keep pinned defaults
and strict clock checks. No runtime edits or additional runs for this audit.
