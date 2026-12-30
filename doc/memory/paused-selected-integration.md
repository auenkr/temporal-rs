# Paused replication and selected schedule handover integration

Candidate 16d4bae8679de790c40e4aef5ff1993e12353217 on
wip/dec30-paused-selected-b38f9771f starts at b38f9771f, the evidence
commit above main f0ab2897d at integration time.

The History range is c03bf0986..2fa92f726. The scheduler branch diverged
at b4d3a0548 and includes older copies of the shared actions. Its selected
handover work starts after 280bbf526 and ends at 264a05028. Both ranges
had identical starting blobs on the integration base for all affected
paths. The two disjoint six-file patches applied without conflicts and
each resulting set matched its source tip. Earlier scheduler work and
shared action copies were excluded. The sole workflow delta adds the
paused LOW assertion and a third SQL observation to history-tiered-ack.
Both senders remain selectable through the existing matrix. The shared
actions, CI, evals and scheduler selectors are unchanged.

## What the focused evidence covers

- [Tiered ACK](history-tiered-replication-ack.md) includes Go control
  52747812250 and corrected Rust sender 52749712290. Paused LOW advanced
  past the HIGH signal while two HIGH tasks replayed across epochs. Both
  standbys converged at 2097152 with three events. This checks empty scans
  under pause. A live LOW payload and full rate limiting remain outside scope.
- [Selected scheduler handover](schedule-selected-handover.md) includes
  52735075286 with scheduler_mixed and eval-scheduler-chain. Two fresh
  controls, selected SKIP and BUFFER_ONE, and the unblocked waiter passed.
  These are guarded manual starts. The ordinary full matrix does not enable
  the scheduler fixture or invoke the standalone tiered workflow.

## Combined Actions verification

The CI API listed zero runs for the candidate before a single full=true
dispatch of [52752806733](https://github.com/auenkr/temporal-rs/actions/runs/52752806733).

Attempt 1 passed on 2026-12-30 from 12:45:40 to 13:11:42 UTC (26m02s
including queue time). Twelve jobs passed. The full route skipped only
the affected-package selector, job 163273806254. The workspace log
confirms both tiered lane guard tests, the query timeout test and the
final heartbeat retry test passed. The cross-language comparison matched
9,893 protobuf messages including seven named cases, 8,937 byte-identical.
[Final verification](https://github.com/auenkr/temporal-rs/actions/runs/52752806733/job/163287983686)
confirmed 22 scenarios per result in 23 files spanning all 16 service
combinations with repeated all-Go controls.

| Job | Job ID | Seconds | Artifact ID |
| --- | --- | ---: | --- |
| check | 163273735365 | 836 | none |
| Build Rust | 163273735932 | 873 | 18243151167 |
| Build Go | 163273736081 | 145 | 18241524379 |
| rust_frontend_history | 163282397533 | 541 | 18243047251 |
| baseline | 163282397548 | 397 | 18243530834 |
| rust_history | 163282397555 | 545 | 18243492808 |
| rust_frontend | 163282397595 | 596 | 18243935586 |
| rust_together | 163282397606 | 558 | 18243119222 |
| rust_matching | 163282397616 | 593 | 18241679979 |
| rust_frontend_matching | 163282397652 | 555 | 18242479139 |
| rust_history_matching | 163282397743 | 569 | 18242443495 |
| All combinations passed | 163287983686 | 5 | none |
