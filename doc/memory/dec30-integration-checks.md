# Combined runs and focused checks

Each full run below passed all 13 jobs including the final combination
check. Each had eight nonempty, unexpired evaluation artifacts at review.

| Head | Actions | Aggregate job |
| --- | --- | --- |
| 7ab086061 | 52613639280 | 162862459585 |
| a96ef8a09 | 52614305687 | 162840756722 |
| 5b65202af | 52615951416 | 162848737549 |
| 19254f0a3 | 52617598626 | 162861924931 |
| f1a92cb1c | 52620583107 | 162871966976 |
| 73433b7d3 | 52622434317 | 162868468066 |
| fa03e3e8c | 52623404565 | 162880387557 |
| 63268ed66 | 52624955834 | 162899857138 |
| aed676640 | 52626978258 | 162899387043 |
| fb8a5465f | 52629696984 | 162899348264 |
| 6e85da39c | 52631359773 | 162928316404 |
| 1ef33faae | 52634098053 | 162918618234 |
| 842b94144 | 52637664710 | 162926613482 |

The full matrix does not select every manual case. In particular 842b94144
inherits the schedule setup failure in 52636926644. Hold it and descendants
until the corrected handoff and full checks on 94622d833 pass.

* Direct History runs 52627280146 and 52631363276 each checked four reset
  hops with two clock checks and both running and closed callback cases.
  The second also removed the recorded parent twice and protected unrelated
  new runs. Runs 52637680626 and 52645208049 checked all four combinations
  of successor and parent presence with graceful replacement and SIGKILL.
* Controller run 52634232365 passed eight bounds cases, two local invocation
  receipts and four dual replays. Run 52641305454 passed eleven resize cases,
  two local receipts, 1 to 3 then 3 to 2 workers and three dual replays.
  The provider was simulated.
* Mapped Verify run 52642978236 checked task 1048583 in the Go dead-letter
  queue before acknowledgment release and after source cleanup for both
  senders. Rust as receiver recovered after 80 failures without that entry.
  This remains a behavioral difference. Run 52642981852 verified normal
  mutation delivery before acknowledgment and cleanup in both directions.
* Run 52645290783 used 06f6d2f1e plus a temporary workflow. The HTTP deadline
  parser test passed with 32 SDK and HTTP measurements and 16 terminal replays.
  Short QueryWorkflow error bodies require separate coverage.
