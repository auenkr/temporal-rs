"""Validate the two SDK timer histories and the stopped SQL reader receipts."""
import base64
import copy
import json
import os
from pathlib import Path
import runpy
import sys
import uuid

sdk = runpy.run_path(str(Path(__file__).with_name("check-sdk-canary.py")))
require = sdk["require"]
task = ["WORKFLOW_TASK_SCHEDULED", "WORKFLOW_TASK_STARTED", "WORKFLOW_TASK_COMPLETED"]
types = ["WORKFLOW_EXECUTION_STARTED", *task, "ACTIVITY_TASK_SCHEDULED",
         "ACTIVITY_TASK_STARTED", "ACTIVITY_TASK_TIMED_OUT", *task,
         "TIMER_STARTED", "TIMER_STARTED", "TIMER_FIRED", *task,
         "TIMER_CANCELED", "WORKFLOW_EXECUTION_COMPLETED"]


def check(events):
    require([(int(e["eventId"]), e["eventType"]) for e in events] ==
            [(i, "EVENT_TYPE_" + t) for i, t in enumerate(types, 1)], "sequence")
    start = events[0]["workflowExecutionStartedEventAttributes"]
    require(start["workflowType"]["name"] == "TimerTimeout" and
            start["taskQueue"]["name"] == "sdk-canary", "start")
    activity = events[4]["activityTaskScheduledEventAttributes"]
    begun = events[5]["activityTaskStartedEventAttributes"]
    expired = events[6]["activityTaskTimedOutEventAttributes"]
    require(activity["activityType"]["name"] == "SlowTimerActivity" and
            activity["startToCloseTimeout"] == "2s" and activity["retryPolicy"]["maximumAttempts"] == 1 and
            begun["scheduledEventId"] == "5" and begun["attempt"] == 1 and
            expired["scheduledEventId"] == "5" and expired["startedEventId"] == "6" and
            expired["failure"]["timeoutFailureInfo"]["timeoutType"] == "TIMEOUT_TYPE_START_TO_CLOSE", "timeout")
    long, short = [e["timerStartedEventAttributes"] for e in events[10:12]]
    fired = events[12]["timerFiredEventAttributes"]
    canceled = events[16]["timerCanceledEventAttributes"]
    require(long["startToFireTimeout"] == "60s" and short["startToFireTimeout"] == "2s" and
            long["workflowTaskCompletedEventId"] == short["workflowTaskCompletedEventId"] == "10" and
            long["timerId"] != short["timerId"] and fired["timerId"] == short["timerId"] and
            fired["startedEventId"] == "12" and canceled["timerId"] == long["timerId"] and
            canceled["startedEventId"] == "11" and canceled["workflowTaskCompletedEventId"] == "16", "timers")
    payload, = events[-1]["workflowExecutionCompletedEventAttributes"]["result"]["payloads"]
    require(json.loads(base64.b64decode(payload["data"], validate=True)) == "StartToClose/fired/canceled", "result")


root = Path(sys.argv[1])
runs = set()
for arm in ("gggg", "rrrr"):
    def read(name):
        return json.loads((root / arm / name).read_text())

    peers = read("before.json")
    require(peers == read("after.json") and set(peers) == set(sdk["ROLES"]) and
            len({p["pid"] for p in peers.values()}) == 4, "peers")
    impl = "go" if arm == "gggg" else "rust"
    require(all(p["impl"] == impl and p["pid"] > 0 and p["path"] == os.environ[impl.upper()+"_SERVER"]
                and p["namespace"] == peers["frontend"]["namespace"] for p in peers.values()), "fallback")
    receipt = read("timer.json")
    run = receipt["run"]
    require(uuid.UUID(run).int and run not in runs and receipt["result"] == "StartToClose/fired/canceled", "identity")
    runs.add(run)
    events = read(run + ".json")["events"]
    check(events)
    require(f"{arm} SQL run={run} events=18 current=1 visibility=1 stale=rejected" in
            (root / f"sql-{arm}.txt").read_text().splitlines(), "SQL")
    for i, attr, key, value, reason in [
        (6, "activityTaskTimedOutEventAttributes", "startedEventId", "5", "timeout"),
        (12, "timerFiredEventAttributes", "startedEventId", "11", "timers"),
        (16, "timerCanceledEventAttributes", "startedEventId", "12", "timers"),
        (17, None, "eventId", "19", "sequence"),
    ]:
        bad = copy.deepcopy(events)
        (bad[i][attr] if attr else bad[i])[key] = value
        try:
            check(bad)
        except ValueError as exc:
            require(str(exc) == reason, "wrong control")
        else:
            raise ValueError("accepted corrupt " + reason)
    print(arm, run, receipt["result"], "events=18 controls=4 SQL=verified")
