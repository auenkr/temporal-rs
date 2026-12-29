"""Check public SDK identity, typed payloads and both visibility snapshots."""
import base64
import json
import os
from pathlib import Path
import runpy
import sys
import uuid

sdk = runpy.run_path(str(Path(__file__).with_name("check-sdk-canary.py")))
require = sdk["require"]


def decode(payload):
    return json.loads(base64.b64decode(payload["data"], validate=True))


def check(d, arm):
    before = d["before.json"]
    require(before == d["after.json"] and set(before) == set(sdk["ROLES"]) and
            len({row["pid"] for row in before.values()}) == 4, "processes")
    req = d["search.json"]
    ns = req["namespace"]
    for role, letter in zip(sdk["ROLES"], arm, strict=True):
        impl = "go" if letter == "g" else "rust"
        row = before[role]
        require(row["namespace"] == ns and row["impl"] == impl and row["pid"] > 0
                and row["path"] == os.environ[impl.upper() + "_SERVER"], "fallback")
    runs = req["runs"]
    require(req["fields"] == {"ProbeLabel": 2, "ProbeScore": 3}, "types")
    require(set(runs) == {"red", "blue"} and len(set(runs.values())) == 2, "runs")
    task = ["WORKFLOW_TASK_SCHEDULED", "WORKFLOW_TASK_STARTED", "WORKFLOW_TASK_COMPLETED",
            "UPSERT_WORKFLOW_SEARCH_ATTRIBUTES"]
    types = ["WORKFLOW_EXECUTION_STARTED", *task, "WORKFLOW_EXECUTION_SIGNALED",
             *task, "WORKFLOW_EXECUTION_COMPLETED"]
    for i, name in enumerate(("red", "blue"), 1):
        rid = runs[name]
        require(uuid.UUID(rid).int, "invalid run")
        events = d[rid + ".json"]["events"]
        require([(int(e["eventId"]), e["eventType"]) for e in events] ==
                list(enumerate(["EVENT_TYPE_" + t for t in types], 1)), "history sequence")
        for pos, prefix, offset, phase, status in [(4, "", 0, "open", "Running"),
                                                    (9, "done-", 10, "closed", "Completed")]:
            attr = events[pos]["upsertWorkflowSearchAttributesEventAttributes"]
            fields = attr["searchAttributes"]["indexedFields"]
            label, score = prefix + name, i + offset
            require(int(attr["workflowTaskCompletedEventId"]) == pos and
                    {k: decode(v) for k, v in fields.items()} ==
                    {"ProbeLabel": label, "ProbeScore": score}, "upsert")
            snapshot = d[phase + ".json"]
            query = f"ProbeLabel = '{label}' AND ProbeScore = {score}"
            require(len(snapshot) == 3 and snapshot[query] == dict(
                id=name, run=rid, label=label, score=score, status=status, count=1), phase)
        require(decode(events[-1]["workflowExecutionCompletedEventAttributes"]["result"]["payloads"][0])
                == "done-" + name, "result")
    require(d["open.json"]["ProbeLabel = 'red' AND ProbeScore = 2"] == 0 and
            d["closed.json"]["ProbeLabel IN ('red', 'blue') OR ProbeScore < 10"] == 0, "negative")
    return ns, *runs.values()


seen = set()
failures = []
for arm in ("gggg", "rrrr"):
    try:
        ids = check(sdk["read"](Path(sys.argv[1]) / arm), arm)
        require(seen.isdisjoint(ids), "shared evidence")
        seen.update(ids)
        print(arm, *ids, "upserts=4 events=22 queries=6")
    except (ValueError, KeyError, OSError) as error:
        failures.append(arm)
        print(arm, "failed", error)
require(not failures, f"failed arms {failures}")
