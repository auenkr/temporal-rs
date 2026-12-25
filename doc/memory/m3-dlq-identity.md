# Exact timer identities in the DLQ History comparison

On d6c32781, Worker 51798244510 SDK job 160138033178 failed TestDLQHistory at answer 46. Event 2 had Go workflow FIRST1 and Rust workflow SECOND. Both had namespace 92cb8db8-cd58-45af-9053-a6118730f2af, run 10e60dd8-74e9-4ac6-838d-199546d61ccf and visibility time 2026-12-26T14:42:29.001Z. The run published no artifacts or raw target IDs. The exact random suffixes cannot be recovered from those logs.

The fixture searches increasing decimal suffixes for two workflow IDs on shard 1. A string replacer checking target-1 before target-11 renders the second as FIRST1. The regression reproduces this example, exercises both orders and rejects unknown IDs, including a longer prefix match and a literal role label. It verifies that run and namespace fields containing the same text remain intact and unequal event IDs or workflow roles still differ.

Normalize the decoded timer workflow field by equality before rendering. Keep the existing generated task ID check, count, sorted full payload comparison, RPC results and Go/Rust/Go handoff. The live fixture now logs the generated targets. No production changes.

Worker components 51801887095 passed on f85859c6. Job 160147272123 recorded TestDLQHistory/timer-identity and the full live TestDLQHistory (20.97 seconds). The generated Go targets ended in 2 and 7, Rust targets in 5 and 6. The deterministic subtest covers the prefix case regardless of these random choices. DLQ takeover, jobs, deployment and scheduling checks passed.

Final f85859c6b17f69bd822c6e0f3e25512a4c031323 CI 51801887096 job 160149989737 passed 16 combinations × 22 scenarios. The general Worker remained disabled and all eight isolated replacement identities were checked, including PID 53831 → 55850 in the four-Rust-service case. Only this comparison fixture and its memory note differ from d6c32781.
