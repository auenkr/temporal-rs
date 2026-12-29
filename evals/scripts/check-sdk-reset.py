"""Reconcile both public histories at the recorded reset boundary."""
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
signal = "WORKFLOW_EXECUTION_SIGNALED"
prefix = ["WORKFLOW_EXECUTION_STARTED", *task, signal, *task[:2]]
base_types = prefix + [task[-1], signal, *task, "WORKFLOW_EXECUTION_TERMINATED"]
reset_types = prefix + ["WORKFLOW_TASK_FAILED", signal, *task, signal, *task, "WORKFLOW_EXECUTION_COMPLETED"]


def decode(payloads):
    payload, = payloads["payloads"]
    return json.loads(base64.b64decode(payload["data"], validate=True))


def check(d, arm):
    before = d["before.json"]
    require(before == d["after.json"] and set(before) == set(sdk["ROLES"]) and
            len({row["pid"] for row in before.values()}) == 4, "processes")
    req = d["request.json"]
    ns = req["namespace"]
    for role, letter in zip(sdk["ROLES"], arm, strict=True):
        impl = "go" if letter == "g" else "rust"
        row = before[role]
        require(row["namespace"] == ns and row["impl"] == impl and row["pid"] > 0
                and row["path"] == os.environ[impl.upper() + "_SERVER"], "fallback")
    old, new = d["runs.json"]["base"], d["runs.json"]["reset"]
    require(old != new and all(uuid.UUID(x).int for x in (old, new, req["requestId"])) and
            req["workflowExecution"] == {"workflowId": "reset-signals", "runId": old}, "run IDs")
    point = int(req["workflowTaskFinishEventId"])
    require(point == len(prefix) + 1 and not req.get("resetReapplyExcludeTypes")
            and not req.get("resetReapplyType"), "reset point")
    base, reset = (d[x + ".json"]["events"] for x in (old, new))
    for events, types in ((base, base_types), (reset, reset_types)):
        require([(int(e["eventId"]), e["eventType"]) for e in events] ==
                list(enumerate(["EVENT_TYPE_" + t for t in types], 1)), "history sequence")
        start = events[0]["workflowExecutionStartedEventAttributes"]
        require(start["workflowType"]["name"] == "ResetSignals" and
                start["taskQueue"]["name"] == "sdk-canary", "start")
    require(base[:point-1] == reset[:point-1], "changed prefix")
    original = base[point-1]["workflowTaskCompletedEventAttributes"]
    failure = reset[point-1]["workflowTaskFailedEventAttributes"]
    require(failure["cause"] == "WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW" and
            failure["baseRunId"] == old and failure["newRunId"] == new and
            int(original["startedEventId"]) == int(failure["startedEventId"]) == point-1 and
            int(original["scheduledEventId"]) == int(failure["scheduledEventId"]) == point-2, "reset lineage")
    expected = [("before", "A"), ("after", "B"), ("finish", "C")]
    for events, count in ((base, 2), (reset, 3)):
        signals = [e["workflowExecutionSignaledEventAttributes"] for e in events
                   if e["eventType"] == "EVENT_TYPE_" + signal]
        require([(s["signalName"], decode(s["input"])) for s in signals] == expected[:count], "signals")
    result = decode(reset[-1]["workflowExecutionCompletedEventAttributes"]["result"])
    require(d["result.json"] == result == "ready/A/B/C", "result")
    page = d["visibility.json"]
    require(not page.get("nextPageToken") and len(page["executions"]) == 2 and
            all(x["execution"]["workflowId"] == "reset-signals" and x["type"]["name"] == "ResetSignals"
                and x.get("closeTime") for x in page["executions"]) and
            {x["execution"]["runId"]: x["status"] for x in page["executions"]} ==
            {old: "WORKFLOW_EXECUTION_STATUS_TERMINATED", new: "WORKFLOW_EXECUTION_STATUS_COMPLETED"},
            "visibility")
    return ns, old, new


def controls(d, arm, old, new):
    for reason, mutate in [
        ("reset point", lambda b: b["request.json"].update(workflowTaskFinishEventId="4")),
        ("changed prefix", lambda b: b[new+".json"]["events"][0].update(eventTime="invalid")),
        ("reset lineage", lambda b: b[new+".json"]["events"][7]["workflowTaskFailedEventAttributes"].update(newRunId=old)),
        ("signals", lambda b: b[new+".json"]["events"][8]["workflowExecutionSignaledEventAttributes"].update(signalName="before")),
        ("history sequence", lambda b: b[new+".json"]["events"].pop(8)),
        ("history sequence", lambda b: b[new+".json"]["events"].insert(9, b[new+".json"]["events"][8])),
        ("result", lambda b: b.update({"result.json": "ready/A/C"})),
        ("visibility", lambda b: b["visibility.json"]["executions"].pop()),
    ]:
        bad = copy.deepcopy(d)
        mutate(bad)
        try:
            check(bad, arm)
        except ValueError as error:
            require(str(error) == reason, f"unexpected rejection {error}")
        else:
            raise ValueError(f"accepted {reason}")


if __name__ == "__main__":
    seen = set()
    failures = []
    for arm in ("gggg", "rrrr"):
        try:
            data = sdk["read"](Path(sys.argv[1]) / arm)
            ns, old, new = check(data, arm)
            require(seen.isdisjoint((ns, old, new)), "shared evidence")
            seen.update((ns, old, new))
            controls(data, arm, old, new)
            print(arm, ns, old, new, "point=8 prefix=7 reapplied=after base=13 reset=17 result=ready/A/B/C controls=8")
        except (ValueError, KeyError, OSError) as error:
            failures.append(arm)
            print(arm, "failed", error)
    require(not failures, f"failed arms {failures}")
