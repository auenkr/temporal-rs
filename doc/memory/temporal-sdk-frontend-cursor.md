# Frontend cursor transfer on a closed SDK history

On `6bdb5cc37` take `30588740e`, `c52f586a7` and the manual-only cleanup
together. [Actions 52472844500](https://github.com/auenkr/temporal-rs/actions/runs/52472844500/job/162328411893)
passed at `c52f586a7f34a4bf286297209e1074cd2b74edf7` via the temporary branch
trigger. [Artifact 18124012945](https://github.com/auenkr/temporal-rs/actions/runs/52472844500/artifacts/18124012945)
has digest `sha256:0cc66d2b0184b96ac2bda865b2449316ab02fa4f738a5e9b18c9c67e33a0307a`.
For retained public checks use CANARY_CURSOR=true and check-sdk-history.py.

One Go SDK v1.51.0 client traversed canary-01 run
`01a2c0b7-7ce3-7872-99d6-49194c6e4abb` twice on the same PostgreSQL pair.
It continued as new to `214a0631-bd2d-4c3b-a03d-581e27c521c8`.
Only Frontend changed. Go History, Matching and system Worker kept their
original process identities. Go was pinned to `6f1263af4e13f70502187053004d4680d582e043`.

| Requested size | After page | Frontend PID transition | First resumed event |
| --- | --- | --- | --- |
| 3 | 2 | Go 22354 → Rust 23185 | 10 |
| 3 | 5 | Rust 23185 → Go 23221 | 25 |
| 17 | 2 | Go 23221 → Rust 23279 | 57 |
| 17 | 5 | Rust 23279 → Go 23315 | 142 |

The SDK saved each opaque next token before stopping Frontend. The
launcher renamed the barrier file only after checking the new owner.
The checker matches each saved token to the preceding response and
following request. Both traversals matched all 349 events from the
pre-swap SDK iterator and stopped PostgreSQL, in order with contiguous
IDs. All nine runs closed. 48 public and 15 SQL rejection controls passed.

The SQL checker compared every nonempty page boundary to the ordered
history_node rows. In this setup MaximumPageSize limited persistence
nodes, each containing a batch of one or more events. Go's SQL history
store issues a cursor for a full page and the history manager flattens
the batches. The 210 nodes gave 70 full pages of three plus an empty
terminal page (71 calls, up to six events per page). At 17 there were
12 full pages plus six nodes (13 calls, up to 29 events per page).
Follow the token until exhausted even when the event count differs
from the requested size.

Initial run 52471403614 hit connection refused on rollback while the
SDK channel reconnected. The correction polls DescribeWorkflowExecution
for the same closed predecessor before presenting the saved token.
This covers graceful Frontend replacement after recovery. It does not
prove uninterrupted availability, History replacement, concurrent
appends, archival or cross-database token compatibility.
