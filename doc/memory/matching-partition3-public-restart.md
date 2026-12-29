# Public partition 3 restart after lost acknowledgement

Branch wip/dec29-acb703 starts at b3834b924, a descendant of 829fde410.
Earlier synthetic runs 52193256878 and 52198276389 did not poll through
Frontend. Run 52190994928 observed forwarding without Matching replacement.

Runner-only overlays select partition 3 for both writes on fresh fixture
queues. Go History loses the first successful Matching response. Rust
History replays after takeover. The first public poll goes to the root
or directly to partition 3. Observe the actual physical acknowledgement,
outcome, reader watermark and deletion result independently of routing.
Compare physical keys and bytes, queue and subqueue watermarks, and the
single public attempt across graceful Matching restarts and both swaps.

After replacement, ForceLoad initializes the reader without polling.
Wait 16 seconds before the root duplicate poll to separate deletion age
from delivery order. The original token must complete with the exact
result. The audit requires one start and one completion. This controlled
placement cannot establish the actual order in the historical incident.

## Public delivery evidence

[Actions 52445553422](https://github.com/auenkr/temporal-rs/actions/runs/52445553422)
at 0aad8c7e51c1f6ba233e13f1a53f437672085a5c passed all eight cases
against Go 6f1263af4e13f70502187053004d4680d582e043 on disposable
PostgreSQL 17.5. [Go origin](https://github.com/auenkr/temporal-rs/actions/runs/52445553422/job/162238806889)
and [Rust origin](https://github.com/auenkr/temporal-rs/actions/runs/52445553422/job/162238806684)
each ran both routes with both receivers. Each case recorded two accepted
priority tasks, one attempt-one public start, no token from the second
poll and one verified completion. Both task tables were empty for the
fixture queue at completion and the immediate final check.

| Matching origin → receiver | Forwarded first run | Local first run |
| --- | --- | --- |
| Go → Go | 01a2c006-dfd7-76d9-8e0b-a11d63b411c9 | 01a2c007-e2ec-72d9-bbac-71035fb7514f |
| Go → Rust | 01a2c008-ed15-7db5-a48b-219b0a2aad6a | 01a2c009-fb1d-71c2-8784-55708050d283 |
| Rust → Go | 01a2c002-cfa2-73f3-8548-b789e486ea7f | 01a2c003-d15c-7548-a6ad-6e1dff4fa614 |
| Rust → Rust | 01a2c004-d312-799d-9238-b0592eebd6cf | 01a2c005-d4e4-714a-a188-ebc9775e3c80 |

**Forwarded first.** ID 1 advanced the reader to 1 and deletion below 2
removed one row. Only the original ID 2 survived pickup, the started
checkpoint and restart. The receiver acknowledged ID 2 at watermark
100000 and deletion below 100001 removed one row.

**Local first.** ID 2 passed zero tasks at watermark 0. No deletion ran
despite reader ages of 22831–24877 ms. Both original rows survived pickup,
the started checkpoint and restart. The receiver forwarded IDs 1 then 2.
Their acknowledgements advanced to 1 then 100000. Deletions below 2 and
100001 each removed one row. The earlier out-of-order local acknowledgement
did not persist as a skip.

**Persisted state.** The queue and subqueue 0 matched throughout. Both
were 0 at staging and started under lease 1. Immediately following graceful
replacement, lease 1 held 1 for forwarded pickup and 0 for local pickup.
At final read lease 2 retained those same values even with no tasks left.
The reader's in-memory 100000 was not a persisted checkpoint at that time.
No later flush, abrupt death or natural selection frequency is inferred.

The controlled local case reproduces the two-row symptom on both services.
There is no demonstrated Rust divergence or reason to change GC. Keep the
original default-routing checks separate. The focused caller triggers only
on wip/dec29-acb703 and leaves the default acknowledgement trace untouched.

## Abrupt replacement control

The separate wip/dec29-acb703-crash branch starts from aff761d1d.
Use the same public calls, route controls, timers and receiver warm-up.
After the started checkpoint, kill only Matching and require wait status
SIGKILL for its exact PID before reading the original task rows and
watermarks with no Matching child. Start the replacement only after that
read. Verify its PID and executable, the unchanged peers, the second
public poll, completion on the original token, attempt audit and SQL cleanup.
This covers a process death with PostgreSQL still available.

[Actions 52448809247](https://github.com/auenkr/temporal-rs/actions/runs/52448809247)
passed all eight cases at 172f11f21a087e027fa30e528648897dd0b8cbbb.
The test parent observed SIGKILL on these Matching PIDs before the
outage SQL read and replacement launch.

| Matching owners | Job | Forwarded first PID | Local first PID |
| --- | --- | ---: | ---: |
| Go → Go | 162249573934 | 24427 | 25453 |
| Go → Rust | 162249573934 | 26420 | 27408 |
| Rust → Go | 162249573544 | 24712 | 25675 |
| Rust → Rust | 162249573544 | 26652 | 27608 |

All eight cases showed persisted queue and subqueue 0 watermarks of 0
at lease 1 while Matching was dead and immediately after replacement.
The final SQL snapshot still showed 0 for both at lease 2. In the
forwarded cases, graceful shutdown had persisted 1 at the same boundary.
The crash therefore separates task deletion from acknowledgement metadata
persistence. It occurred before the first durable watermark advance.

* Forwarded pickup acknowledged ID 1 at reader watermark 1 and deleted
  one row below 2. The identical ID 2 remained through the outage. The
  receiver acknowledged 2 at 100000 and deleted one row below 100001.
* Local pickup acknowledged ID 2 at watermark 0 and deleted nothing.
  Both original rows remained through the outage. The receiver acknowledged
  1 then 2 at 1 then 100000. Each deletion removed one row.

Every second public poll returned no token, the original token completed
with the expected result, and the audit counted one start and one completion.
Completion and final SQL reads showed zero physical tasks. No Go/Rust
divergence was observed. This does not test a crash after a persisted
watermark of 1 or loss of PostgreSQL. Keep the crash delta separate from
the graceful evidence on aff761d1d.

## Confirmed prefix before process death

The isolated ACK 1 follow-up starts at 802ee4f3a. Run only forwarded
pickup with both origins and both receivers. Wait for the unmodified
periodic Matching flush. The activity start-to-close timeout alone is
extended to two minutes. Require lease 1, queue and subqueue 0 ACK 1
and the identical ID 2 before SIGKILL, while down and after replacement
before load. Require the receiver to acknowledge ID 2 through 100000
and delete one row below 100001. Keep the public duplicate, original
completion, audit and empty-table checks.

[Actions 52451306212](https://github.com/auenkr/temporal-rs/actions/runs/52451306212)
passed all four forwarded cases at 1386987c42ce35a9378df76d456afc49b72e6f35.
The parent confirmed each PID died by SIGKILL before the outage SQL read.

| Matching owners | Job | Killed PID | Reader age at first ACK (ms) |
| --- | --- | ---: | ---: |
| Go → Go | 162257817420 | 27168 | 25491 |
| Go → Rust | 162257817420 | 28644 | 23010 |
| Rust → Go | 162257817730 | 24864 | 22940 |
| Rust → Rust | 162257817730 | 26406 | 23351 |

In every case ID 1 advanced the reader to 1 and deletion below 2
removed one row. The started SQL snapshot still showed 0. The subsequent
durable, dead and replaced reads all showed lease 1, both watermarks at 1
and the unchanged ID 2. The replacement acknowledged ID 2 at 100000,
deleted exactly one row below 100001 and never acknowledged ID 1. The
final SQL snapshot showed lease 2 and both watermarks still at 1.
Completion and final reads found no physical tasks. The second public
poll returned no token and the original token completed exactly once.

No Go/Rust difference was observed. This covers the interval after the
first row was deleted and the prefix persisted. It does not establish
public behavior with both rows still stored at watermark 1. The earlier
watermark 0 cases were not repeated.
