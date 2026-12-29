"""Verify live Go to Rust to Go replacement for one role at a time."""
import base64
import copy
import json
import os
import runpy
import sys
from pathlib import Path

sdk = runpy.run_path(str(Path(__file__).with_name("check-sdk-canary.py")))
require, load, roles = sdk["require"], sdk["load"], sdk["ROLES"]
mode = os.getenv("CANARY_CRASH", "false")
require(mode in ("true", "false"), "unknown crash mode")
crash = mode == "true"
held = os.getenv("CANARY_ACTIVITY_CRASH") == "true"
require(not held or crash, "activity barrier without crash")


def verify_activity(desc, events, wid, rid, aid):
    info = desc["workflowExecutionInfo"]
    require(info["execution"] == {"workflowId": wid, "runId": rid}
            and info["status"] == "WORKFLOW_EXECUTION_STATUS_RUNNING", "wrong open run")
    pending, = desc["pendingActivities"]
    require(pending["activityId"] == aid and pending["activityType"]["name"] == "Retry"
            and pending["state"] == "PENDING_ACTIVITY_STATE_STARTED"
            and pending["attempt"] == 2, "wrong pending activity")
    types = [e["eventType"] for e in events]
    for kind in ("WORKFLOW_EXECUTION_SIGNALED", "TIMER_FIRED", "ACTIVITY_TASK_SCHEDULED"):
        require(types.count("EVENT_TYPE_" + kind) == 1, "missing pre-crash event")
    require("EVENT_TYPE_ACTIVITY_TASK_COMPLETED" not in types, "early completion")


def verify_result(directory, wid, rid, history):
    scheduled, started, completed = [e for e in history if e["eventType"].startswith("EVENT_TYPE_ACTIVITY_TASK_")]
    attrs = scheduled["activityTaskScheduledEventAttributes"]
    aid = attrs["activityId"]
    require(aid and attrs["activityType"]["name"] == "Retry", "wrong scheduled activity")
    start = started["activityTaskStartedEventAttributes"]
    end = completed["activityTaskCompletedEventAttributes"]
    require(start["scheduledEventId"] == end["scheduledEventId"] == scheduled["eventId"]
            and end["startedEventId"] == started["eventId"], "wrong activity links")
    payload, = end["result"]["payloads"]
    require(json.loads(base64.b64decode(payload["data"], validate=True)) == wid + "/attempt-2",
            "wrong activity result")
    for suffix, attempt in (("attempt-1", 1), ("attempt-2", 2), ("return", 2)):
        require(load(directory / f"{wid}-{suffix}.json") == [wid, rid, aid, attempt],
                "wrong callback identity")
    return aid


def verify_death(row, role, wid, rid, old, new):
    require(row == {"role": role, "workflow": wid, "run": rid, "signal": "SIGKILL",
                    "pid": old["pid"], "from": old["impl"], "to": new["impl"]},
            "wrong death record")


def transitions(role, before, middle, final):
    require(len({before[role]["pid"], middle[role]["pid"], final[role]["pid"]}) == 3,
            "reused owner")
    for stage, impl in ((middle, "rust"), (final, "go")):
        require(set(stage) == set(roles), "wrong roles")
        require(len({row["pid"] for row in stage.values()}) == 4, "PID collision")
        for name in roles:
            if name != role:
                require(stage[name] == before[name], "changed peer")
                continue
            pid = stage[name]["pid"]
            require(type(pid) is int and pid > 0, "bad pid")
            require(stage[name] == dict(before[name], impl=impl, pid=pid,
                                        path=os.environ[impl.upper() + "_SERVER"]), "wrong owner")


def verify_live(role, data, directory):
    middle = load(directory / "canary-01-after.json")
    initial, final = data["before.json"], data["after.json"]
    require(initial == load(directory / "canary-01-before.json"), "early replacement")
    require(middle == load(directory / "canary-02-before.json"), "changed between runs")
    require(final == load(directory / "canary-02-after.json"), "changed after rollback")
    transitions(role, initial, middle, final)
    peer = next(name for name in roles if name != role)
    for name, field, value in [(role, "pid", initial[role]["pid"]),
                               (role, "path", os.environ["GO_SERVER"]),
                               (peer, "pid", -1)]:
        bad = copy.deepcopy(middle)
        bad[name][field] = value
        try:
            transitions(role, initial, bad, final)
        except ValueError:
            continue
        raise ValueError("accepted incorrect replacement")
    deaths = {p.name for p in directory.glob("*-death.json")}
    require(deaths == ({"canary-01-death.json", "canary-02-death.json"} if crash else set()),
            "unexpected death evidence")
    for wid, old, new in (("canary-01", initial, middle), ("canary-02", middle, final)):
        rid = data[wid + ".result"][1]
        require(load(directory / (wid + ".resume")) == [wid, rid], "handoff identity")
        if crash:
            death = load(directory / (wid + "-death.json"))
            verify_death(death, role, wid, rid, old[role], new[role])
            for change in ({"signal": "SIGTERM"}, {"pid": new[role]["pid"]}, {"run": "wrong"}):
                try:
                    verify_death({**death, **change}, role, wid, rid, old[role], new[role])
                except ValueError:
                    continue
                raise ValueError("accepted incorrect death record")
        history = data[rid + ".json"]["events"]
        if held:
            aid = verify_result(directory, wid, rid, history)
        prefix = None
        for stage in ("before", "after"):
            path = directory / f"{wid}-{stage}-open"
            require(load(path / "query.json") == [wid, rid, "waiting/" + wid], "wrong state")
            page = load(path / "visibility.json")
            row, = page["executions"]
            require(not page.get("nextPageToken") and not row.get("closeTime")
                    and row["status"] == "WORKFLOW_EXECUTION_STATUS_RUNNING"
                    and row["execution"] == {"workflowId": wid, "runId": rid}, "not open")
            events = load(path / (rid + ".json"))["events"]
            require(len(events) >= 4 and events == history[:len(events)], "history prefix changed")
            if held:
                desc = load(path / "describe.json")
                verify_activity(desc, events, wid, rid, aid)
                for change in ({"activityId": ""}, {"attempt": 1}, {"state": "PENDING_ACTIVITY_STATE_SCHEDULED"}, {}):
                    bad = copy.deepcopy(desc)
                    bad["pendingActivities"][0].update(change)
                    try:
                        verify_activity(bad, events if change else history, wid, rid, aid)
                    except ValueError:
                        continue
                    raise ValueError("accepted incorrect activity evidence")
            else:
                require(all(e["eventType"] != "EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED"
                            for e in events), "early signal")
            if prefix is not None:
                require(events[:len(prefix)] == prefix, "lost events")
            prefix = events
        print(role, wid, rid, "open before and after, prefix preserved")
    print(role, "owner PIDs", initial[role]["pid"], middle[role]["pid"], final[role]["pid"])


root = Path(sys.argv[1])
require(not os.path.samefile(os.environ["GO_SERVER"], os.environ["RUST_SERVER"]), "same binary")
require({p.name for p in root.iterdir() if p.is_dir()} == {"gggg", *roles}, "missing arm")
ids, namespaces = set(), set()
for arm in ("gggg", *roles):
    evidence = sdk["read"](root / arm)
    role = None if arm == "gggg" else arm
    runs = sdk["validate"](evidence, "gggg", role)
    sdk["controls"](evidence, "gggg", role)
    namespace = evidence["before.json"]["frontend"]["namespace"]
    require(namespace.startswith("evals-canary-") and namespace not in namespaces, "namespace reuse")
    namespaces.add(namespace)
    require(ids.isdisjoint(runs), "shared run")
    ids.update(runs)
    actual = sdk["outcomes"](evidence, runs)
    if role is None:
        baseline = actual
    else:
        verify_live(role, evidence, root / arm / "live")
        require(actual == baseline, f"{arm} differs from Go")
    print(arm, "verified", len(runs), "closed runs")
require(len(ids) == 45, "wrong execution total")
if held:
    print("8 in-flight SIGKILL recoveries, 45 distinct closed runs, 170 rejection controls passed")
elif crash:
    print("8 SIGKILL recoveries, 45 distinct closed runs, 106 rejection controls passed")
else:
    print("8 live replacements, 45 distinct closed runs, 82 rejection controls passed")
