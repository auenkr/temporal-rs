"""Instrument only disposable Actions checkouts, then join History to Go Matching."""
import os
from pathlib import Path
import sys


def insert(path, anchor, replacement):
    source = path.read_text()
    if source.count(anchor) != 1:
        raise SystemExit(f"unexpected trace site in {path}")
    path.write_text(source.replace(anchor, replacement))


def instrument():
    history = Path("go/service/history")
    call = "resp, err := addActivityTask(ctx,"
    for file, kind, task, event in [
        ("transfer_queue_task_executor_base", "transfer", "task", "ScheduledEventID"),
        ("timer_queue_active_task_executor", "retry", "task", "EventID"),
        ("timer_queue_standby_task_executor", "retry", "activityTask", "EventID"),
    ]:
        trace = (f'println("M5_DISPATCH {kind}", {task}.GetRunID(), {task}.{event}, '
                 f'{task}.TaskID, {task}.Stamp, time.Now().UnixNano())\n\t')
        insert(history / (file + ".go"), call, trace + call)

    call = "e.historyClient.RecordActivityTaskStarted(ctx, recordStartedRequest)"
    insert(Path("go/service/matching/matching_engine.go"), "return " + call, """
    m5Response, m5Err := """ + call + """
    if m5Err == nil {
        r := recordStartedRequest
        println("M5_STARTED", m5Response.GetAttempt(), r.WorkflowExecution.GetRunId(),
            r.ScheduledEventId, r.GetClock().GetClock(), r.Stamp,
            m5Response.GetStartedTime().AsTime().UnixNano(),
            m5Response.GetCurrentAttemptScheduledTime().AsTime().UnixNano())
    }
    return m5Response, m5Err""")

    trace = Path("rust/evals/activity-dispatch.rs").read_text()
    call = "dispatch::activity_task(api, self.matching.as_ref(), request).await?;"
    for file in ["transfer.rs", "background.rs"]:
        insert(Path("rust/crates/temporal-server/src/services/history") / file, call, trace + call)


def verify():
    logs = Path(os.environ["RESULTS"]) / "namespace-logs"
    starts, dispatches = [], []
    for path in sorted(logs.glob("*.log")):
        cell = path.name.split("-")[0]
        for line in path.read_text(errors="replace").splitlines():
            if line.startswith(("M5_STARTED ", "M5_DISPATCH ")):
                print(path.name, line)
                marker, label, run, event, clock, stamp, *times = line.split()
                key = (cell, run, event, int(clock), int(stamp))
                rows = starts if marker == "M5_STARTED" else dispatches
                rows.append((key, label, *map(int, times)))

    # The held workflow never starts on standby. Match the retry back to its
    # own source transfer, never to a neighbouring dispatch in wall-clock order.
    [(key, attempt, started, due)] = [row for row in starts if row[0][0] == "standby"]
    _, run, event, clock, stamp = key
    [(source, first, _, _)] = [row for row in starts if row[0][:2] == ("active", run)]
    if (attempt, first, event, source[2]) != ("2", "1", "5", "5") or min(clock, source[3]) <= 0:
        raise SystemExit("unexpected activity identity")
    if {kind for k, kind, _ in dispatches if k == source} != {"transfer"}:
        raise SystemExit("missing or ambiguous source transfer")
    winners = [(kind, sent) for k, kind, sent in dispatches if k == key and sent <= started]
    [kind] = {kind for kind, _ in winners}
    stamped = os.environ["ACTIVITY_PROMOTION"].startswith("stamped")
    if stamp != source[4] + int(stamped):
        raise SystemExit("dispatch stamp disagrees with source retry policy")
    print(f"M5_WINNER run={run} kind={kind} task={clock} stamp={stamp} "
          f"dispatch_offsets_ns={[sent - due for _, sent in winners]} start_offset_ns={started - due}")


if os.environ.get("GITHUB_ACTIONS") != "true":
    raise SystemExit("requires disposable Actions checkout")
{"instrument": instrument, "verify": verify}[sys.argv[1]]()
