# Open history growth during Frontend cursor transfer

On `0835a0306` take `4ad99b2c9` and the manual-only cleanup together.
[Actions 52474439375](https://github.com/auenkr/temporal-rs/actions/runs/52474439375/job/162333631547)
passed at `4ad99b2c9c5ff0e4a7cf7ef47f17fa56296139bb` via a temporary
branch trigger. [Artifact 18126430068](https://github.com/auenkr/temporal-rs/actions/runs/52474439375/artifacts/18126430068)
has digest `sha256:1ca2406731bf2181b4c846b2e929a625540cbff0b30da2e1445e119d34176d4e`.
Use CANARY_OPEN_CURSOR=true for the retained public history checker.

The same official Go SDK v1.51.0 application ran on pinned Go
`6f1263af4e13f70502187053004d4680d582e043` first, then with Frontend
replacement on a separate fresh database pair. Go History, Matching and
system Worker stayed up throughout the second traversal.

| Observation | Go control | Go → Rust → Go Frontend |
| --- | ---: | ---: |
| Settled events before paging | 328 | 328 |
| After append-1 following page 2 | 332 | 332 |
| After append-2 following page 5 | 336 | 336 |
| Pages at requested size 17 | 12 | 12 |
| Final open page event IDs | 312–336 | 312–336 |
| Final persisted predecessor length | 361 | 361 |

The mixed run `01a2c0c5-32d5-7e99-b2d1-fe1e05deaffd` resumed at event
57 on Rust PID 25934 after Go PID 25085 and at 142 on Go PID 25996
after Rust. Each saved token matched both the prior response and the
resuming request. Each append completed its workflow task while the
cursor was outstanding, before the corresponding graceful replacement.

Pinned Go History refreshes mutable state when the persistence cursor
ends and fetches the newly committed range. Both arms included events
329–336 exactly once on the last page. The client then sent finish.
Events 337–361 remained outside the open traversal. Independent SDK
prefixes under history-pages/prefix-{0,1,2} matched the closed histories
event for event. The read-only SQL checker matched all 18 final histories,
executions and visibility rows and 12 current rows. The job passed 54
public and 30 SQL rejection controls.

This covers bounded non-long-poll reads, two settled appends and one
page size. Go served the final page in both arms. Rust History, growth
exceeding a gap fetch, appends racing the last read and simultaneous
service failures remain untested. Closed and soak modes were not rerun.
