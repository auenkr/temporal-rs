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

    if os.getenv("CANARY_RETRY_CONTROL"):
        anchor = "func (e *matchingEngineImpl) AddActivityTask("
        matching = Path("go/service/matching/matching_engine.go")
        source = matching.read_text()
        if source.count(anchor) != 1:
            raise SystemExit("ambiguous Matching activity clock")
        start = source.index("taskInfo := &persistencespb.TaskInfo{", source.index(anchor))
        if os.getenv("CANARY_RETRY_STAMP") == "true":
            anchor = 'e.logger.Info("dropping obsolete activity task",'
            if source.count(anchor) != 1:
                raise SystemExit("missing obsolete drop")
            source = source.replace(anchor, """println("STAMP_DROP", task.event.Data.GetRunId(), task.event.Data.GetScheduledEventId(),
                task.event.Data.GetClock().GetClock(), task.event.Data.GetStamp(), time.Now().UnixNano(), err.Error())
            """ + anchor)
        matching.write_text(source[:start] + """println("STAMP_CLOCK", addRequest.GetExecution().GetRunId(), addRequest.GetScheduledEventId(), addRequest.GetClock().GetClusterId(), addRequest.GetClock().GetShardId(), addRequest.GetClock().GetClock())
        println("M5_ADD", addRequest.GetExecution().GetRunId(),
            addRequest.GetScheduledEventId(), addRequest.GetClock().GetClock(), addRequest.GetStamp(),
            addRequest.GetClock().GetShardId(), now.UnixNano())
        """ + source[start:])

    call = "e.historyClient.RecordActivityTaskStarted(ctx, recordStartedRequest)"
    insert(Path("go/service/matching/matching_engine.go"), "return " + call, """
    println("M5_POLL", recordStartedRequest.WorkflowExecution.GetRunId(), recordStartedRequest.ScheduledEventId,
        recordStartedRequest.GetClock().GetClock(), recordStartedRequest.Stamp, recordStartedRequest.RequestId, time.Now().UnixNano())
    m5Response, m5Err := """ + call + """
    if m5Err == nil {
        r := recordStartedRequest
        println("M5_ACCEPT", r.WorkflowExecution.GetRunId(), r.ScheduledEventId, r.GetClock().GetClock(),
            r.Stamp, r.RequestId, m5Response.GetAttempt(), time.Now().UnixNano())
        println("M5_STARTED", m5Response.GetAttempt(), r.WorkflowExecution.GetRunId(),
            r.ScheduledEventId, r.GetClock().GetClock(), r.Stamp,
            m5Response.GetStartedTime().AsTime().UnixNano(),
            m5Response.GetCurrentAttemptScheduledTime().AsTime().UnixNano())
    }
    return m5Response, m5Err""")

    trace = Path("rust/evals/activity-dispatch.rs").read_text()
    for file in ["transfer.rs", "background.rs"]:
        method = "prepare_activity_transfer" if file == "transfer.rs" else "prepare_activity_retry"
        anchor = f"if let Some(request) = api.{method}(task).await? {{"
        insert(Path("rust/crates/temporal-server/src/services/history") / file, anchor, anchor + "\n" + trace)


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
