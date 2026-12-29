# Recovering child completion when the recorded parent is gone

Choose `child_retention=true` alone on History direct ReapplyEvents.
This extends [retained parent redirects](history-reset-child-redirect.md)
from `85163b94e`. The retained-link mode remains independently selectable.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` in
`service/history/api/recordchildworkflowcompleted/api.go` distinguishes a
missing recorded parent at load time from unrelated NotFound errors.
Previously Rust stopped at the first missing execution even when a reset
successor had the matching pending child. Use the persistence helper for
the exact workflow and run. Resolve current at most once, only with
an explicit recorded run and nonempty child first-run ID. Require an
open candidate, the pending initiation and version check, and matching
workflow ID and persisted child start. A candidate requiring a synthesized
start cannot prove the relationship. Return the original missing-run
error on a failed linkage check. Never follow a closed fallback's reset
pointer. Normal redirects retain their 100-hop bound.

## Paired comparison

[Job 162856120916](https://github.com/auenkr/temporal-rs/actions/runs/52627171521/job/162856120916)
at `0c88957fa` passed the service checks on Rust and fresh Go History.
The subsequent formatting step flagged a redundant unindented function
import. [Trace 18190737129](https://github.com/auenkr/temporal-rs/actions/runs/52627171521/artifacts/18190737129)
records both confirmed deletions and both ID reuse controls.

After two resets the fixture calls public DeleteWorkflowExecution on
the original closed parent and waits for its SQL execution row to disappear.
This reproduces the missing execution at notification time. It does not
exercise the retention timer or archival scheduling. The child's start
still names that parent. Wrong and empty first-run IDs and a mismatched
initiation version return the recorded run's exact NotFound. Real child
completion delivers its payload at event 11 of the current reset run.
The pending row disappears. An exact duplicate leaves current execution
version and info unchanged. A closed current also rejects the notification.

Finally start a new parent and child using the same two workflow IDs and
the same initiation event 5. Verify a different child run at event 6.
Replay the previous real completion to the deleted parent. Require the
original missing-run NotFound and unchanged current execution version,
execution info, next ID 10 and pending child bytes. The case covers deletion
of the first parent. Concurrent deletion of a fallback and deletion of an
intermediate link are untested.

[Retained verification](https://github.com/auenkr/temporal-rs/actions/runs/52629950877/job/162865454540)
passed the artifact digest, trace counts, unchanged eval sources, Rust
source byte comparison after removing only the extra import and formatter
checks. Take the net delta from `85163b94e` to omit temporary triggers.
