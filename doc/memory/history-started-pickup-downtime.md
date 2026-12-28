# Started versus unclaimed at the original pickup deadline

Unclaimed control `52219517550`: both replacements closed attempt one with ScheduleToStart and retry state Timeout after downtime through expiry. Earlier `52135620320` picked up after replacement but kept that owner running. This test adds a second replacement after pickup. No passive promotion.

Isolated Actions `52222052459` passed at `008b80c46a67b83abd1747d4e251aa7ff97d2d01`, pinned Go `6f1263af4`, PostgreSQL. Rust → Go → Rust job `161490046618` observed original wake 1048578 on Rust; Go → Rust → Go job `161490046733` observed 1048579 on Go. Both passed six standalone retry tests.

The first swap while Scheduled preserved the stamp, deadline and physical task ID. Matching returned the original attempt in the last four seconds of the 40s window. History was killed after Started and before expiry. CHASM rows and the original physical timer bytes matched across the deadline while stopped. The return process launched after deadline +3s. Its successful pure timer executor return matched the same run and task ID. Attempt, start time and transition count stayed unchanged, without failure or outcome. The original worker token completed attempt one. This proves an observed stale wake, not absence of all future wakes or a simultaneous pickup race.

M2: on `2f80044c5` (pickup observer `8fd7c95a7`, runtime `70082286e`) take `2f2780286` and this note only. Skip the temporary trigger and removal. Keep schedule_to_start, timeout_takeover, pickup_before_deadline and pickup_return true for this path. When merging with `a102c99b8`, keep pickup_overdue false here; that flag is for the unclaimed control only. Preserve both callers' choices, not one branch's defaults over the other. No additional Rust change.
