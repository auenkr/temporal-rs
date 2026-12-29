# Force replication V2

Base `eb02e98d9`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
Register `force-replication-v2` explicitly with
`migration::classic::register_v2` on an isolated registry. V1 registration
does not opt into V2. No live activity implementation or service start
is added.

## Differences from V1

The lifecycle and metadata lookups, buffered listing and user-data child
are shared. V1 schedules generation and verification together as remote
activities. V2 uses one-hour local activities. Its generation callback
schedules verification for that exact page only when verification is
enabled. The selector accounts for generation and verification separately.
The terminal V2 path always waits for user-data completion without a new
version check. Continuations keep the V2 workflow name.

## Probe

The Actions job runs V1 and V2 against separate directories in the same
checkout. V1 retains its exact 51-command check. Both versions cover
missing namespace, missing verification target, fresh start, continuation,
two pages, non-retryable generation failure and late user-data failure.

Local marker histories do not contain the activity arguments. The Go mock
therefore records each local generation and verification input by workflow
ID, activity ID and kind. Rust compares decoded JSON and payload metadata for each
call, checks attempt one and local dispatch, and compares workflow commands
on cold tasks. The replayers use the original execution identity with no
activity implementations. There is no live replication, remote verification,
heartbeat, retry scheduling or process takeover in this fixture.

## Evidence

[Actions 52262676379](https://github.com/auenkr/temporal-rs/actions/runs/52262676379)
at `ce7f392830de92b8aee9abeacbbf992215fa5503`, job 161620148963,
artifact 18037541307, passed both versions and focused Clippy with
warnings denied. The follow-up retains the runner's test formatting.

| Version | Paired replays | Cold tasks | Commands | Local generation and verification inputs |
|---|---:|---:|---:|---:|
| V1 | 7 | 27 | 51 (exact regression gate) | 0 |
| V2 | 7 | 22 | 49 | 10 |

In 52261688226 both replayers passed, but direct comparison exposed
independent clocks and a race between concurrent mock completions.
Two specific rules apply only to V2.

* In the continuation task each worker samples workflow time at its own
  verification marker. Check the last sample timestamp against that
  marker and independently recompute the rate from the interval and
  count change (7 to 8). Compare the remaining fields exactly after
  removing only that timestamp and rate from both JSON values.
* In the second page task, generation of page two and verification of
  page one can finish in either order. Compare the three local markers
  by ID within that task, require IDs 3, 4 and 5 exactly once, require 3
  before 5 and keep the lifecycle command last. Page one's generation
  is on the prior task. Both workers recorded 3, 4, 5 on the passing run.

Earlier 52260847316 started no jobs due to workflow YAML, and
52260996702 stopped at Rust compilation after a shadowed variable.
Neither provides paired evidence. The seven isolated migration names
remain disabled on shared queues. The remaining two are handover V1/V2.
