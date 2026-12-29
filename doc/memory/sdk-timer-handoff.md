# Pending workflow timers across History replacement

The [manual handoff workflow](../../.github/workflows/temporal-sdk-timer-handoff.yml)
extends the [homogeneous timer probe](sdk-timer-timeout.md). It uses the
same pinned Go SDK and terminal activity check. Frontend, Matching and
system Worker stay on Go. Only History changes, once per fresh database
pair. The gggg arm starts with Go History and the grgg arm starts with
Rust History. The application worker stays up.

1. The workflow must catch a typed StartToClose error after one activity
   attempt. It then starts a 180-second timer and a 60-second timer.
   The client publishes its barrier only after events 11 and 12 appear.
2. Before stopping History and after starting its replacement, the launcher
   checks every process identity and takes read-only SQL snapshots. The
   SDK prefix must match all persisted events through event 12, with
   next ID 13, the same run, namespace, shard, current pointer, branch
   and open visibility. Each snapshot runs five negative controls.
3. Each snapshot must also contain two distinct timer_info_maps entries.
   The decoded TimerInfo IDs and started event IDs must match the SDK
   events. Each expiry must equal its original event time plus its delay
   and still be in the future at inspection. The two deadline maps must
   match across owners. This rejects a timer that fired before replacement.
4. The 60-second timer must fire exactly once. The SDK must observe
   cancellation of the 180-second timer. The final check requires
   `StartToClose/fired/canceled`, all 18 events, unchanged history prefix,
   no pending timer rows and exact closed SQL state. Each arm also
   rejects four corrupted history variants and a stale current pointer.

The two-second activity timeout precedes the handoff. Only the workflow
timers span replacement. This is graceful replacement while timers are
pending. Expiry during downtime, cron recurrence, process crashes and
latency bounds are outside the probe. No production changes are needed.

[Actions 52522949283, job 162496729064](https://github.com/auenkr/temporal-rs/actions/runs/52522949283/job/162496729064)
passed at `215ff150a` with [artifact 18146217196](https://github.com/auenkr/temporal-rs/actions/runs/52522949283/artifacts/18146217196)
on 2026-12-29. Both arms returned `StartToClose/fired/canceled` with
18 events each, two pending timers before and after the swap, and none
at close. All 30 negative controls passed. The workflow now has only
manual dispatch. Integrate the net change from `d0a8becae` and preserve
other dedicated modes in the launcher and SQL reader.

| History | Run | Branch |
|---|---|---|
| Go → Rust | `01a2c1d8-3b47-72ca-9836-edff7f58aa8e` | `01a2c1d8-3b47-7337-bda0-f2caca3d9149` |
| Rust → Go | `b2dbe10f-5c77-4480-a5f4-3d08f4cd47a7` | `c4464df9-5949-4155-9434-4c720d0e6b12` |

## Short timer due during downtime

Select `expire_offline` on the same manual workflow. The default still
checks both deadlines before and after an ordinary live replacement.
The outage case keeps the same SDK workflow, activity timeout, 60-second
and 180-second delays, two-minute workflow limit and five-minute client
context. Only the client's barrier wait uses the outer context because
the usual 40-second poll would end before the first deadline.

After SIGTERM, StopService waits for a clean process exit. The launcher
requires History to be absent from the process map and the short
deadline still in the future. It waits until one second beyond the
earlier persisted expiry and records a second SQL snapshot while
History is still stopped. The open execution, event prefix, current
pointer, branch, running visibility and two timer rows must remain
unchanged. Only the short timer may be due. The second sample is named
`stopped` in this mode. There is no requirement for two timers to remain
pending after the new owner starts.

The launcher saves three Unix nanosecond timestamps in `live/outage.json`
before invoking StartStoppedHistory. The checker requires
`stopped < short deadline < sample <= checked < long deadline`.
It rejects three invalid boundaries per arm. The SDK requires event 13
to be a fire after the stopped SQL check and replays the full history.
The history checker binds that single fire to event 12 and cancellation
to event 11. The closed SQL reader checks the original branch and zero
remaining timer rows. This exercises a single graceful outage on one
runner clock. It does not measure a recovery latency guarantee.

[First outage run](https://github.com/auenkr/temporal-rs/actions/runs/52524892041/job/162503353428)
failed the fixture's 18-event assumption. [Retained inspection](https://github.com/auenkr/temporal-rs/actions/runs/52526607938)
showed one fire at event 13 on both stacks. Both scheduled a sticky task
at 14, observed ScheduleToStart timeout at 15 and completed a normal
queue task at 16–18. The long timer was canceled at 19 and the workflow
closed at 20. The SDK returned the expected result but the early count
check prevented replay and closed SQL verification.

The offline checker accepts the direct 18-event path or that exact
20-event fallback, including task queue kinds, timeout type and event
references. The default and static cases still require 18 events.

[Live producer 52526727130](https://github.com/auenkr/temporal-rs/actions/runs/52526727130/job/162509584641)
at `2e789161c` passed both live scenarios, both SDK replays and open and
closed SQL checks. Its final Python comparison failed because it still
enumerated the direct sequence even when it selected the fallback.
[Corrected retained verification 52528696732](https://github.com/auenkr/temporal-rs/actions/runs/52528696732/job/162516253492)
at `2e78eb12b` passed on [artifact 18147891307](https://github.com/auenkr/temporal-rs/actions/runs/52526727130/artifacts/18147891307)
and the two earlier static and pending-handoff artifacts. It checked
producer IDs, revisions, digests, Go pin, both task sequences, manual
dispatch and negative controls including missing and duplicate fires.
The live producer remains red. No further service run was used.

| History | Run | Events | Stopped | Short deadline | Stopped SQL complete | Fire |
|---|---|---:|---:|---:|---:|---:|
| Go → Rust | `01a2c1ef-03df-7569-8576-cef75f06457d` | 18 | 1798549999189095748 | 1798550058559643075 | 1798550059596336639 | 1798550060068245883 |
| Rust → Go | `e6353a93-681a-490f-bb53-d45a5936226f` | 20 | 1798550075323002857 | 1798550134712389264 | 1798550135756743742 | 1798550135897887901 |

Both histories had one short fire, one long cancellation, the expected
result and no remaining timer rows. The first experiment observed sticky
fallback in both directions, so the event count is not owner-specific.
Take the net change from `3f4aafcf6`. Exclude intermediate triggers.
