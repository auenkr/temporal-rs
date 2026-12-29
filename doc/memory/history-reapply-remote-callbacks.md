# Remote workflow completion callback attachments

Base `02dc8f3cc`. Manual **History direct ReapplyEvents** input
`remote_callbacks=true` enables options with two HTTP Nexus callbacks per
request. Rust and pinned Go History each use new running and terminated
executions in the disposable global namespace. The Frontend and Matching
are Go. The URLs are loopback placeholders and the target workflows stay
open during registration checks.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` checks attached request
IDs in service/history/ndc/workflow_resetter.go before emitting another
options event. chasm/lib/workflow/workflow.go uses WithReusedRequestID.
A warm source event retry and a different source event carrying the same
attachment request must leave history, task stamp, row version and counts
unchanged. Rust checks request IDs before selecting a running mutation.
The rebuilt run checks its own retained requests. The ordinary client
options writer remains guarded. The replay writer stages new callbacks
with the new root during reset, or updates the existing validated root
and inserts the new children without replacing the existing collection.

[Service job 162749774630](https://github.com/auenkr/temporal-rs/actions/runs/52596119643/job/162749774630)
at `0f12ccc4d` passed the paired behavior checks, then failed rustfmt on two
line wraps. Both implementations produced the following CHASM totals.

| Observation | Callback count | Encoded bytes |
| --- | ---: | ---: |
| First request twice in one batch | 2 | 116 |
| Warm retry | 2 | 116 |
| Next request, same priority | 4 | 232 |
| Third request, changed priority | 6 | 350 |
| New event ID, same third request | 6 | 350 |
| Closed run reset | 2 | 118 |
| New event ID, same reset request | 2 | 118 |

The fixture decodes the workflow root and every expected callback child
from PostgreSQL. It checks path, request ID, registration time against the
local history event, URL, headers, standby status, attempt zero and total
encoded API callback size. It retains the priority and request event
pointers, original closed history and mixed time-skipping rejection checks.

Scope is workflow registration. Update-level attachments on direct
reapplication, time skipping, unknown callback variants and legacy HSM
registration remain guarded. This comparison does not exercise delivery,
retry, scheduler tokens, concurrent close, or unknown CHASM components.

[Retained verification 162753144655](https://github.com/auenkr/temporal-rs/actions/runs/52597096897/job/162753144655)
passed on artifact 18175788203. It verified the producer and digest,
25 direct RPCs, the time-skipping guard, all 14 callback and 18 option
snapshots in matched owner sequences, unchanged eval and other Rust code,
and byte equality after formatting the producer chasm.rs. Go and Rust
format checks passed. Original push filters restored, temporary verifier
removed.
