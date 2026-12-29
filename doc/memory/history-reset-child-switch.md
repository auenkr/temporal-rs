# Child completion after History replacement

Choose `child_swap=true` alone in History direct ReapplyEvents. Base
`509ac75a5` includes [reset forwarding](history-reset-child-redirect.md)
and [missing-parent fallback](history-reset-child-retention.md).
No service changes. Go Frontend and Matching remain in place.

[Job 162879757321](https://github.com/auenkr/temporal-rs/actions/runs/52634192620/job/162879757321)
at `ee64ed799` passed all four cases and formatting.
[Trace 18192679999](https://github.com/auenkr/temporal-rs/actions/runs/52634192620/artifacts/18192679999)
records distinct processes and increasing parent shard ranges.

| Original parent | History replacement | Shard range |
| --- | --- | --- |
| Retained | Go to Rust | 2 to 3 |
| Retained | Rust to Go | 3 to 4 |
| Deleted | Go to Rust | 4 to 5 |
| Deleted | Rust to Go | 5 to 6 |

Each case starts a new parent and child and resets the parent twice.
For deletion, wait for the original row to disappear after public deletion
before stopping History. Keep the child unpolled across the graceful swap.
Check both executables and PIDs. Require identical parent info and version
(3), pending child bytes and child execution info across replacement.
Both current rows must be running with next event IDs 11 and 3. The
pending entry points to the same child started at 6. The child still names
the original parent and matches initiation 5 and its version.

Reject wrong first-run identity before real completion. Require the result
at event 11, no remaining pending row and unchanged parent SQL after a
duplicate. Deleted cases also reject empty first-run ID, wrong version,
closed current and stale delivery after reusing both workflow IDs. Verify
the unrelated pending row and parent info and version remain unchanged.

[Initial run](https://github.com/auenkr/temporal-rs/actions/runs/52631416070)
passed the first handoff then lost the replacement when the case context
was canceled. Launch under the suite lifetime because the next case uses
the same process. Each case still bounds its SQL and delivery checks.
This covers graceful replacement before polling, without testing crashes,
an in-flight completion or timer-driven retention. Take the net delta
from `509ac75a5` to omit temporary triggers.
