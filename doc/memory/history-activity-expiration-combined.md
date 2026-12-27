# Activity expiration combined comparison

Coordinator-confirmed Actions passes on the exact prior revisions:

- 52069071065 at `7c72d100df91cb1be34ccd914aea62509264327f`: four failure-limit pairs including enabled retry stamps and paused final attempts.
- 52069870467 at `2eb0c6c347a33f4d0d8e817ae88728abf5f1f3b9`: timeout retention and timeout-first comparison.

Original expiration run 52070429641 was still running at consolidation. These prior results do not validate this merge.

The 90-minute job builds once and runs the original expiration controls, duration update admission, shortened deadline delivery and both-overdue restart as separate Go/Rust History pairs with Go peers. Each uses fresh databases and requires its own record count (14, 16, 10, 4 respectively), takeover sequence and exact normalized diff. Later comparisons still run after a scenario failure if the build succeeded. The overdue pair checks durable outcome, not Matching enqueue order.
