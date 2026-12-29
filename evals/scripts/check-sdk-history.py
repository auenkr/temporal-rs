"""Check bounded public history traversals against independent SDK iteration."""
import copy
import os
import runpy
import sys
from pathlib import Path

sdk = runpy.run_path(str(Path(__file__).with_name("check-sdk-canary.py")))
require = sdk["require"]


def verify(pages, size, ns, run, successor, expected):
    require(3 <= len(pages) <= 512, "page count")
    seen, events, token = set(), [], ""
    for index, (req, reply) in enumerate(pages):
        require(req["namespace"] == ns and req["maximumPageSize"] == size
                and req["execution"] == {"workflowId": "canary-01", "runId": run}
                and req.get("nextPageToken", "") == token, "wrong request")
        token = reply.get("nextPageToken", "")
        require(bool(token) == (index < len(pages) - 1) and token not in seen, "cursor")
        seen.add(token)
        batch = reply.get("history", {}).get("events", [])
        require(batch or not token, "empty intermediate page")
        for event in batch:
            require(event["eventId"] == str(len(events) + 1), "event sequence")
            events.append(event)
    require(len(events) >= 325, "short run")
    require(events[-1]["workflowExecutionContinuedAsNewEventAttributes"]["newExecutionRunId"]
            == successor, "wrong continuation")
    require(events == expected, "iterator mismatch")


root = Path(sys.argv[1])
require(not os.path.samefile(os.environ["GO_SERVER"], os.environ["RUST_SERVER"]), "same binary")
require({p.name for p in root.iterdir() if p.is_dir()} == {"gggg", "rrrr"}, "arm set")
ids, namespaces = set(), set()
for arm in ("gggg", "rrrr"):
    directory = root / arm
    data = sdk["read"](directory)
    runs = sdk["validate"](data, arm, long_history=True)
    sdk["controls"](data, arm, long_history=True)
    ns = data["before.json"]["frontend"]["namespace"]
    require(ns.startswith("evals-canary-") and ns not in namespaces, "namespace reuse")
    namespaces.add(ns)
    require(ids.isdisjoint(runs), "run reuse")
    ids.update(runs)
    _, run, _, successor, _, _ = data["canary-01.result"]
    expected = data[run + ".json"]["events"]
    timers = [e for e in expected if e["eventType"].startswith("EVENT_TYPE_TIMER_")]
    for start, fired in zip(timers[::2], timers[1::2], strict=True):
        attrs = fired["timerFiredEventAttributes"]
        require(attrs["startedEventId"] == start["eventId"] and
                attrs["timerId"] == start["timerStartedEventAttributes"]["timerId"], "timer link")
    for size in (3, 17):
        pages = sdk["load"](directory / "history-pages" / f"{size}.json")
        verify(pages, size, ns, run, successor, expected)
        for change in ("drop", "duplicate", "reverse", "token", "repeat", "extra", "run", "link", "payload"):
            bad = copy.deepcopy(pages)
            batch = bad[1][1]["history"]["events"]
            if change == "drop":
                batch.pop(0)
            elif change == "duplicate":
                batch.append(batch[-1])
            elif change == "reverse":
                batch.reverse()
            elif change == "token":
                bad[1][0]["nextPageToken"] = "wrong"
            elif change == "repeat":
                bad[1][1]["nextPageToken"] = bad[0][1]["nextPageToken"]
            elif change == "extra":
                bad[-1][1]["nextPageToken"] = "extra"
            elif change == "run":
                bad[1][0]["execution"]["runId"] = successor
            elif change == "link":
                last = [e for _, r in bad for e in r.get("history", {}).get("events", [])][-1]
                last["workflowExecutionContinuedAsNewEventAttributes"]["newExecutionRunId"] = run
            else:
                batch[0]["eventType"] = "EVENT_TYPE_UNSPECIFIED"
            try:
                verify(bad, size, ns, run, successor, expected)
            except ValueError:
                continue
            raise ValueError("accepted " + change)
        print(arm, run, "requested", size, "pages", len(pages), "events", len(expected), "next", successor)
    outcomes = sdk["outcomes"](data, runs)
    if arm == "gggg":
        baseline = outcomes
    else:
        require(outcomes == baseline, "application event order or results differ")
require(len(ids) == 18, "wrong run count")
print("18 closed runs and 64 public rejection controls passed")
