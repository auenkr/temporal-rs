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


def check_pages(d, ns, runs):
    token = ""
    query = "ProbeLabel IN ('red', 'green') AND ProbeScore >= 1"
    order = ("green", "red", None)
    if change:
        query = "ProbeLabel IN ('red', 'green', 'done-blue') AND ProbeScore >= 1"
        order = ("green", "red", "blue", None)
        require((d["before-count.json"], d["after-count.json"]) == (2, 3), "membership")
    for i, name in enumerate(order):
        req, page = d[f"request-{i}.json"], d[f"page-{i}.json"]
        require(req["namespace"] == ns and req["pageSize"] == 1 and
                req["query"] == query and
                req.get("nextPageToken", "") == token, "cursor request")
        rows = page.get("executions", [])
        if name is None:
            require(not rows and not page.get("nextPageToken"), "terminal page")
            return
        next_token = page.get("nextPageToken", "")
        require(next_token != token and base64.b64decode(next_token, validate=True)
                and len(rows) == 1, "cursor progress")
        token = next_token
        row = rows[0]
        status = "COMPLETED" if name == "blue" else "RUNNING"
        require(row["execution"] == dict(workflowId=name, runId=runs[name]) and
                row["status"] == "WORKFLOW_EXECUTION_STATUS_" + status, "page identity")
        fields = row["searchAttributes"]["indexedFields"]
        expected = ("done-blue", 12) if name == "blue" else (name, labels.index(name) + 1)
        require((decode(fields["ProbeLabel"]), decode(fields["ProbeScore"])) == expected, "page aliases")


def check(d, arm, directory):
    before = d["before.json"]
    after = d["after.json"]
    require(set(before) == set(after) == set(sdk["ROLES"]) and
            len({row["pid"] for row in before.values()}) == 4, "processes")
    req = d["search.json"]
    ns = req["namespace"]
    initial = "gggg" if arm == "frontend" else arm
    for role, letter in zip(sdk["ROLES"], initial, strict=True):
        impl = "go" if letter == "g" else "rust"
        row = before[role]
        require(row["namespace"] == ns and row["impl"] == impl and row["pid"] > 0
                and row["path"] == os.environ[impl.upper() + "_SERVER"], "fallback")
    runs = req["runs"]
    if swap:
        live = directory / "live"
        target = "frontend" if change or arm in ("gggg", "rrgg") else "history"
        require(sdk["load"](live / "canary-01-before.json") == before and
                sdk["load"](live / "canary-01-after.json") == after and
                sdk["load"](live / "canary-01.resume") == runs, "barrier")
        require(all(before[r] == after[r] for r in before if r != target), "other peers")
        new = "go" if arm == "frontend" or before[target]["impl"] == "rust" else "rust"
        pid = after[target]["pid"]
        require(pid > 0 and pid not in {r["pid"] for r in before.values()} and
                after[target] == dict(impl=new, namespace=ns, pid=pid,
                                      path=os.environ[new.upper() + "_SERVER"]), "replacement")
        require(d["open.json"] == d["resumed.json"], "open visibility changed")
        require(d["before-aliases.json"] == d["after-aliases.json"] and
                set(d["before-aliases.json"].values()) == set(req["fields"]), "namespace aliases")
        for rid in runs.values():
            for stage in ("before", "after"):
                prefix = sdk["load"](live / stage / (rid + ".json"))["events"]
                require(prefix == d[rid + ".json"]["events"][:5], "open history changed")
    else:
        require(before == after, "static processes")
    require(req["fields"] == {"ProbeLabel": 2, "ProbeScore": 3}, "types")
    require(set(runs) == set(labels) and len(set(runs.values())) == len(labels), "runs")
    if pages:
        check_pages(d, ns, runs)
    task = ["WORKFLOW_TASK_SCHEDULED", "WORKFLOW_TASK_STARTED", "WORKFLOW_TASK_COMPLETED",
            "UPSERT_WORKFLOW_SEARCH_ATTRIBUTES"]
    types = ["WORKFLOW_EXECUTION_STARTED", *task, "WORKFLOW_EXECUTION_SIGNALED",
             *task, "WORKFLOW_EXECUTION_COMPLETED"]
    for i, name in enumerate(labels, 1):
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
            require(len(snapshot) == len(labels) + 1 and snapshot[query] == dict(
                id=name, run=rid, label=label, score=score, status=status, count=1), phase)
        require(decode(events[-1]["workflowExecutionCompletedEventAttributes"]["result"]["payloads"][0])
                == "done-" + name, "result")
    require(d["open.json"]["ProbeLabel = 'red' AND ProbeScore = 2"] == 0 and
            d["closed.json"]["ProbeLabel IN ('red', 'blue') OR ProbeScore < 10"] == 0, "negative")
    return ns, *runs.values()


seen = set()
failures = []
swap = os.environ.get("CANARY_SEARCH_SWAP") == "true"
pages = os.environ.get("CANARY_SEARCH_PAGES") == "true"
change = os.environ.get("CANARY_SEARCH_CHANGE") == "swap"
labels = ("red", "blue", "green") if pages else ("red", "blue")
arms = ("gggg", "rrgg", "grgg", "rggg") if swap else ("gggg", "rrrr")
if pages:
    require(swap, "missing replacement")
    arms = ("frontend", "gggg", "rggg") if change else ("gggg", "rrgg")
for arm in arms:
    try:
        directory = Path(sys.argv[1]) / arm
        ids = check(sdk["read"](directory), arm, directory)
        require(seen.isdisjoint(ids), "shared evidence")
        seen.update(ids)
        if change:
            print(arm, *ids, "upserts=6 events=33 exact_pairs=12 counts=2/3 pages=green/red/done-blue/empty")
        elif pages:
            print(arm, *ids, "upserts=6 events=33 exact_pairs=12 filtered_counts=2 pages=1/1/0")
        else:
            print(arm, *ids, "upserts=4 events=22", "queries=9" if swap else "queries=6")
    except (ValueError, KeyError, OSError) as error:
        failures.append(arm)
        print(arm, "failed", error)
require(not failures, f"failed arms {failures}")
