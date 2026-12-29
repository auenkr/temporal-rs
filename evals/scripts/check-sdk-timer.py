"""Validate the two SDK timer histories and the stopped SQL reader receipts."""
import base64
import copy
import json
import os
from pathlib import Path
import runpy
import sys
import uuid

live = os.environ.get("CANARY_TIMER_HANDOFF") == "true"
expiry = os.environ.get("CANARY_TIMER_EXPIRY") == "true"
sdk = runpy.run_path(str(Path(__file__).with_name("check-sdk-canary.py")))
require = sdk["require"]
task = ["WORKFLOW_TASK_SCHEDULED", "WORKFLOW_TASK_STARTED", "WORKFLOW_TASK_COMPLETED"]
types = ["WORKFLOW_EXECUTION_STARTED", *task, "ACTIVITY_TASK_SCHEDULED",
         "ACTIVITY_TASK_STARTED", "ACTIVITY_TASK_TIMED_OUT", *task,
         "TIMER_STARTED", "TIMER_STARTED", "TIMER_FIRED", *task,
         "TIMER_CANCELED", "WORKFLOW_EXECUTION_COMPLETED"]


def check(events):
    fallback = expiry and len(events) == 20
    expected = types
    if fallback:
        expected = types[:13] + ["WORKFLOW_TASK_SCHEDULED", "WORKFLOW_TASK_TIMED_OUT"] + types[13:]
    require([(int(e["eventId"]), e["eventType"]) for e in events] ==
            [(i, "EVENT_TYPE_" + t) for i, t in enumerate(expected, 1)], "sequence")
    if fallback:
        sticky = events[13]["workflowTaskScheduledEventAttributes"]
        timeout = events[14]["workflowTaskTimedOutEventAttributes"]
        normal = events[15]["workflowTaskScheduledEventAttributes"]
        started = events[16]["workflowTaskStartedEventAttributes"]
        completed = events[17]["workflowTaskCompletedEventAttributes"]
        require(sticky["taskQueue"]["kind"] == "TASK_QUEUE_KIND_STICKY" and
                timeout["timeoutType"] == "TIMEOUT_TYPE_SCHEDULE_TO_START" and
                timeout["scheduledEventId"] == "14" and not int(timeout.get("startedEventId", 0)) and
                normal["taskQueue"]["kind"] == "TASK_QUEUE_KIND_NORMAL" and
                normal["taskQueue"]["name"] == "sdk-canary" and started["scheduledEventId"] == "16" and
                completed["scheduledEventId"] == "16" and completed["startedEventId"] == "17", "sticky fallback")
    start = events[0]["workflowExecutionStartedEventAttributes"]
    require(start["workflowType"]["name"] == ("TimerHandoff" if live else "TimerTimeout") and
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
    canceled = events[-2]["timerCanceledEventAttributes"]
    require(long["startToFireTimeout"] == ("180s" if live else "60s") and
            short["startToFireTimeout"] == ("60s" if live else "2s") and
            long["workflowTaskCompletedEventId"] == short["workflowTaskCompletedEventId"] == "10" and
            long["timerId"] != short["timerId"] and fired["timerId"] == short["timerId"] and
            fired["startedEventId"] == "12" and canceled["timerId"] == long["timerId"] and
            canceled["startedEventId"] == "11" and canceled["workflowTaskCompletedEventId"] == str(len(events)-2), "timers")
    payload, = events[-1]["workflowExecutionCompletedEventAttributes"]["result"]["payloads"]
    require(json.loads(base64.b64decode(payload["data"], validate=True)) == "StartToClose/fired/canceled", "result")


def verify_window(proof, short, long):
    require(proof["stopped"] < short < proof["sample"] <= proof["checked"] < long, "outage window")


def check_handoff(before, after, arm, run, events, read):
    prefix = "live/timer-timeout"
    require(read(prefix+"-before.json") == before and read(prefix+"-after.json") == after, "manifests")
    pid = after["history"]["pid"]
    impl = "rust" if arm == "gggg" else "go"
    new = dict(before["history"], pid=pid, impl=impl, path=os.environ[impl.upper()+"_SERVER"])
    require(pid > 0 and pid not in {p["pid"] for p in before.values()} and
            after == dict(before, history=new), "replacement")
    require(read(prefix+".resume") == ["timer-timeout", run] and
            read(prefix+"-before-open/"+run+".json")["events"] == events[:12], "prefix")
    stage = "stopped" if expiry else "after"
    held = read(prefix+"-before-sql.json")
    require(held == read(prefix+"-"+stage+"-sql.json") and held["Next"] == 13 and held["Run"] == run and
            held["Workflow"] == "timer-timeout" and uuid.UUID(held["Branch"]).int and
            held["Shard"] > 0 and len(held["HistorySHA256"]) == 64, "open SQL")
    deadlines = read("live/before-deadlines.json")
    long, short = [e["timerStartedEventAttributes"]["timerId"] for e in events[10:12]]
    require(deadlines == read("live/"+stage+"-deadlines.json") and set(deadlines) == {long, short} and
            deadlines[long] > deadlines[short] > 0, "deadlines")
    require(f'timer branch={held["Branch"]} next=13 pending=2/2/0' in
            (root / f"sql-{arm}.txt").read_text().splitlines(), "timer SQL")
    if expiry:
        proof = read("live/outage.json")
        require(read("replay.json") == [run, "StartToClose/fired/canceled"], "replay")
        verify_window(proof, deadlines[short], deadlines[long])
        for key, value in (("stopped", deadlines[short]), ("sample", deadlines[short]),
                           ("checked", deadlines[long])):
            try:
                verify_window(dict(proof, **{key: value}), deadlines[short], deadlines[long])
            except ValueError as exc:
                require(str(exc) == "outage window", "wrong window control")
            else:
                raise ValueError("accepted invalid outage window")
        print(arm, "offline at deadline, replay passed, window controls=3")
    print(arm, before["history"]["impl"], "->", impl, "pending=2/2/0 branch", held["Branch"])


root = Path(sys.argv[1])
runs = set()
for arm in ("gggg", "grgg" if live else "rrrr"):
    def read(name):
        return json.loads((root / arm / name).read_text())

    peers = read("before.json")
    require((live or peers == read("after.json")) and set(peers) == set(sdk["ROLES"]) and
            len({p["pid"] for p in peers.values()}) == 4, "peers")
    for role, letter in zip(sdk["ROLES"], arm, strict=True):
        p = peers[role]
        impl = "go" if letter == "g" else "rust"
        require(p["impl"] == impl and p["pid"] > 0 and p["path"] == os.environ[impl.upper()+"_SERVER"]
                and p["namespace"] == peers["frontend"]["namespace"], "fallback")
    receipt = read("timer.json")
    run = receipt["run"]
    require(uuid.UUID(run).int and run not in runs and receipt["result"] == "StartToClose/fired/canceled", "identity")
    runs.add(run)
    events = read(run + ".json")["events"]
    check(events)
    if live:
        check_handoff(peers, read("after.json"), arm, run, events, read)
    require(f"{arm} SQL run={run} events={len(events)} current=1 visibility=1 stale=rejected" in
            (root / f"sql-{arm}.txt").read_text().splitlines(), "SQL")
    controls = [
        (6, "activityTaskTimedOutEventAttributes", "startedEventId", "5", "timeout"),
        (12, "timerFiredEventAttributes", "startedEventId", "11", "timers"),
        (-2, "timerCanceledEventAttributes", "startedEventId", "12", "timers"),
        (-1, None, "eventId", "99", "sequence"),
    ]
    if expiry and len(events) == 20:
        controls.append((14, "workflowTaskTimedOutEventAttributes", "scheduledEventId", "16", "sticky fallback"))
    for i, attr, key, value, reason in controls:
        bad = copy.deepcopy(events)
        (bad[i][attr] if attr else bad[i])[key] = value
        try:
            check(bad)
        except ValueError as exc:
            require(str(exc) == reason, "wrong control")
        else:
            raise ValueError("accepted corrupt " + reason)
    print(arm, run, receipt["result"], f"events={len(events)} controls={len(controls)} SQL=verified")
