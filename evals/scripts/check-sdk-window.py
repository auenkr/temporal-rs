"""Reconcile the public SDK iterator, two cursor traversals and the closed SQL receipt."""
import base64
import json
import os
from pathlib import Path
import runpy
import sys
import uuid

sdk = runpy.run_path(str(Path(__file__).with_name("check-sdk-canary.py")))
require = sdk["require"]


def value(payloads):
    payload, = payloads["payloads"]
    return json.loads(base64.b64decode(payload["data"], validate=True))


def window(events):
    require(len(events) > 1000 and events[0]["workflowExecutionStartedEventAttributes"]
            ["workflowType"]["name"] == "ActivityWindow", "history")
    pending = {}
    scheduled = completed = 0
    for n, e in enumerate(events, 1):
        require(int(e["eventId"]) == n, "sequence")
        kind = e["eventType"].removeprefix("EVENT_TYPE_")
        if kind == "ACTIVITY_TASK_SCHEDULED":
            a = e["activityTaskScheduledEventAttributes"]
            require(a["activityId"] == f"echo-{scheduled:03d}" and a["activityType"]["name"] == "WindowEcho"
                    and value(a["input"]) == scheduled and a["retryPolicy"]["maximumAttempts"] == 1, "schedule")
            pending[n] = (scheduled, None)
            scheduled += 1
            require(len(pending) <= 25 and scheduled <= 250, "width")
        elif kind == "ACTIVITY_TASK_STARTED":
            a = e["activityTaskStartedEventAttributes"]
            key = int(a["scheduledEventId"])
            require(key in pending and pending[key][1] is None and a["attempt"] == 1, "attempt")
            pending[key] = (pending[key][0], n)
        elif kind == "ACTIVITY_TASK_COMPLETED":
            a = e["activityTaskCompletedEventAttributes"]
            key = int(a["scheduledEventId"])
            require(key in pending and pending[key][1] == int(a["startedEventId"]), "completion link")
            index, _ = pending.pop(key)
            require(scheduled >= 25 and value(a["result"]) == index+1, "activity result")
            completed += 1
        else:
            require((n == 1 and kind == "WORKFLOW_EXECUTION_STARTED") or
                    (n == len(events) and kind == "WORKFLOW_EXECUTION_COMPLETED") or
                    kind in {"WORKFLOW_TASK_SCHEDULED", "WORKFLOW_TASK_STARTED", "WORKFLOW_TASK_COMPLETED"},
                    "unexpected event")
    require(scheduled == completed == 250 and not pending, "drain")
    require(value(events[-1]["workflowExecutionCompletedEventAttributes"]["result"]) == list(range(1, 251)), "result")


def traversal(pages, size, events, ns, run):
    token = ""
    seen = set()
    merged = []
    require(len(pages) > 1, "single page")
    for i, (request, response) in enumerate(pages):
        require(request["namespace"] == ns and request["maximumPageSize"] == size and
                request["execution"] == {"workflowId": "activity-window", "runId": run} and
                request.get("nextPageToken", "") == token, "cursor")
        token = response.get("nextPageToken", "")
        require(token not in seen and bool(token) == (i+1 < len(pages)), "token chain")
        seen.add(token)
        merged.extend(response.get("history", {}).get("events", []))
    require(merged == events, "page history")


def reject(fn, reason, obj, key, wrong):
    old = obj[key]
    obj[key] = wrong
    try:
        fn()
    except ValueError as exc:
        require(str(exc) == reason, "wrong control")
    else:
        raise ValueError("accepted " + reason)
    finally:
        obj[key] = old


def handoff(read, arm, run, peers, events):
    prefix = "live/activity-window"
    after = read("after")
    pid = after["history"]["pid"]
    impl = "rust" if arm == "gggg" else "go"
    replacement = dict(peers["history"], pid=pid, impl=impl, path=os.environ[impl.upper()+"_SERVER"])
    require(pid > 0 and pid not in {p["pid"] for p in peers.values()} and
            after == dict(peers, history=replacement) and read(prefix+"-before") == peers and
            read(prefix+"-after") == after, "History replacement")
    require(read(prefix+"-before-open/"+run)["events"] == read(prefix+"-after-open/"+run)["events"]
            == events[:29], "held prefix")
    held = read(prefix+"-before-sql")
    require(held == read(prefix+"-after-sql") and held["Next"] == 30 and held["Run"] == run and
            held["Workflow"] == "activity-window" and uuid.UUID(held["Branch"]).int and
            f'branch={held["Branch"]} pending=25/25/0' in (root / arm / "sql.txt").read_text().splitlines(),
            "held branch")
    starts = read("live/before-starts")
    require(starts == read("live/after-starts") and len(starts) == 25 and
            read("live/callbacks") == {f"echo-{i:03d}": run for i in range(25)}, "callbacks")
    for i, start in enumerate(starts):
        require(start["ID"] == f"echo-{i:03d}" and start["Schedule"] == i+5 and start["Attempt"] == 1
                and start["Started"] == -124 and start["StartNanos"] > 0 and start["Request"], "held start")
    print(arm, "History", peers["history"]["impl"], "->", impl, "pending=25/25/0", held["Branch"])


root = Path(sys.argv[1])
runs = set()
live = os.environ.get("CANARY_WINDOW_HISTORY") == "true"
for arm in ("gggg", "grgg" if live else "rrrr"):
    def read(name):
        return json.loads((root / arm / (name+".json")).read_text())

    peers = read("before")
    ns = peers["frontend"]["namespace"]
    require((live or peers == read("after")) and set(peers) == set(sdk["ROLES"]) and
            len({p["pid"] for p in peers.values()}) == 4, "peers")
    for role, letter in zip(sdk["ROLES"], arm, strict=True):
        p = peers[role]
        impl = "go" if letter == "g" else "rust"
        require(p["pid"] > 0 and p["impl"] == impl and p["namespace"] == ns and
                p["path"] == os.environ[impl.upper()+"_SERVER"], "fallback")
    run = read("window")["run"]
    require(uuid.UUID(run).int and run not in runs and read("outcomes") == list(range(1, 251)), "run")
    runs.add(run)
    events = read(run)["events"]
    window(events)
    if live:
        handoff(read, arm, run, peers, events)
    first = next(e["activityTaskCompletedEventAttributes"] for e in events if "activityTaskCompletedEventAttributes" in e)
    reject(lambda: window(events), "completion link", first, "startedEventId", "0")
    if live:
        reject(lambda: window(events), "completion link", first, "scheduledEventId", "0")
        reject(lambda: window(events), "sequence", events[-1], "eventId", "0")
    require(f"{arm} SQL run={run} events={len(events)} current=1 visibility=1 stale=rejected" in
            (root / arm / "sql.txt").read_text().splitlines(), "SQL")
    for size in (31, 127):
        pages = read(f"history-pages/{size}")
        traversal(pages, size, events, ns, run)
        reject(lambda: traversal(pages, size, events, ns, run), "cursor", pages[1][0], "nextPageToken", "")
        print(arm, run, "events", len(events), "page size", size, "pages", len(pages), "results=250 width=25")
