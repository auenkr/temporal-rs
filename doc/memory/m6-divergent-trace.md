# Divergent reset failure before intentional disconnect

Actions 51842693141 tested 4082b3e0. All four Rust winners reached a valid
v11 reset prefix, then released former-owner task 1048605 on shard 1 with
forwarded cursor 1048601. Each active-history-rust.log ends with a Tokio
worker stack overflow and fatal runtime abort. The fatal lines are untimed.
The job's first mixed delivery and active-go.log transport loss bracket the
failure. All times below are UTC on 2026-12-25.

| Job | Artifact | Tokio thread | Delivery | Frontend transport failure | Final host error |
| --- | --- | --- | --- | --- | --- |
| 160276956971 | 17871331876 | 7087 | 20:33:39.694 | EOF 20:33:39.992 | 20:35:11.856 |
| 160276957340 | 17872075256 | 6307 | 20:41:40.392 | reset 20:41:40.548 | 20:43:12.518 |
| 160276957355 | 17871986896 | 7124 | 20:48:55.903 | reset 20:48:56.167 | 20:50:28.067 |
| 160276957407 | 17871921761 | 6473 | 20:44:49.624 | EOF 20:44:49.827 | 20:46:21.792 |

The final availability error is a consequence of losing History. The cold
Rust/Rust receiver also logged transient startup host errors at 20:41:30,
but subsequently served the reset and the stream. Neither the commit proof
nor the deliberate restart was reached. Do not interpret these as replay
failures or fix them by increasing the readiness timeout. The logs locate
the failing phase, not an exact overflowing frame. Keep the base control
51843199353 separate. It stopped on the former-owner conflict guard without
entering the new divergent branch implementation.

## Scoped commit follow-up

0f0e9769 in 51847832494 moved the failure past commit. Jobs 160293426086,
160293426372, 160293426410 and 160293426444 reached commit proof with the
first acknowledgment withheld at 1048606. All four later stalled with both
cursors at 1048606, before the second signal 1048608 and marker 1048613
were acknowledged. Warm History worker threads 6322 and 6577 overflowed.
Cold cases restarted successfully and the replacement processes 6868 and
7414 logged worker stack overflows on threads 6872 and 7418 in
active-receiver-after-commit.log. This is a later failure than 4082b3e0.
Cursor position alone cannot identify the exact stack frame.
