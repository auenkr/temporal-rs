"""Reconcile both public histories at the recorded reset boundary."""
import argparse
import base64
import copy
import json
import os
from pathlib import Path
import runpy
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


def check(d, arm, live=None):
    before = d["before.json"]
    require((live is not None or before == d["after.json"]) and set(before) == set(sdk["ROLES"]) and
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
    if live is not None:
        verify_swap(live, before, d["after.json"], arm, old, base)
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


def verify_swap(live, before, after, arm, old, base):
    require(live["reset-signals-before.json"] == before and live["reset-signals-after.json"] == after,
            "handoff manifests")
    impl = "rust" if arm == "gggg" else "go"
    pid = after["history"]["pid"]
    replacement = dict(before["history"], impl=impl, pid=pid, path=os.environ[impl.upper() + "_SERVER"])
    require(arm in ("gggg", "grgg") and type(pid) is int and pid > 0 and
            pid not in {p["pid"] for p in before.values()} and after == dict(before, history=replacement),
            "replacement identity")
    require(live["resume"] == ["reset-signals", old] and
            live["committed.json"]["events"] == live["recovered.json"]["events"] == base[:12],
            "handoff history")
    held = live["reset-signals-before-sql.json"]
    require(held == live["reset-signals-after-sql.json"] and held["Workflow"] == "reset-signals" and
            held["Run"] == old and held["Next"] == 13 and uuid.UUID(held["Branch"]).int and
            held["Shard"] > 0 and len(held["HistorySHA256"]) == 64, "held SQL")


def swap_controls(d, arm, live, old):
    for reason, mutate in [
        ("handoff manifests", lambda b: b["reset-signals-before.json"]["frontend"].update(pid=0)),
        ("replacement identity", lambda b: b["reset-signals-after.json"]["history"].update(
            pid=d["before.json"]["history"]["pid"])),
        ("replacement identity", lambda b: b["reset-signals-after.json"]["matching"].update(pid=0)),
        ("handoff history", lambda b: b["recovered.json"]["events"].pop()),
        ("handoff history", lambda b: b["resume"].reverse()),
        ("held SQL", lambda b: b["reset-signals-after-sql.json"].update(Branch=old+"-wrong")),
    ]:
        bad = copy.deepcopy(live)
        mutate(bad)
        try:
            verify_swap(bad, d["before.json"], bad["reset-signals-after.json"], arm, old, d[old+".json"]["events"])
        except ValueError as error:
            require(str(error) == reason, f"unexpected swap rejection {error}")
        else:
            raise ValueError(f"accepted {reason}")


def controls(d, arm, old, new, live=None):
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
            check(bad, arm, live)
        except ValueError as error:
            require(str(error) == reason, f"unexpected rejection {error}")
        else:
            raise ValueError(f"accepted {reason}")


def sql_identity(summary, arm, old, new):
    fields = summary.split()
    require(len(fields) == 10 and fields[:2] == [arm, "SQL"] and
            fields[2].startswith("namespace=") and fields[3:] == [
                f"base={old}", f"reset={new}", f"current={new}", "fork=8",
                "executions=2", "visibility=2", "controls=2"], "SQL identity")
    namespace = uuid.UUID(fields[2].split("=", 1)[1])
    require(namespace.int != 0, "empty SQL namespace")
    return namespace


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--mixed", action="store_true")
    parser.add_argument("--handoff", action="store_true")
    parser.add_argument("--homogeneous", type=Path, help="separate verified baseline archive")
    args = parser.parse_args()
    require(args.mixed or not args.homogeneous, "separate baseline requires mixed mode")
    require(not (args.mixed and args.handoff), "handoff and mixed are separate")
    seen = set()
    failures = []
    arms = ["gggg", "grgg"] if args.handoff else ["gggg", "rrrr"]
    if args.mixed:
        arms.extend(["grgg", "rggg", "rrgg"])
    for arm in arms:
        try:
            root = args.directory
            if args.homogeneous and arm in ("gggg", "rrrr"):
                require(not (root / arm).exists(), "ambiguous baseline")
                root = args.homogeneous
            data = sdk["read"](root / arm)
            live = None
            if args.handoff:
                path = root / arm / "live"
                live = sdk["read"](path)
                live["resume"] = sdk["load"](path / "reset-signals.resume")
            ns, old, new = check(data, arm, live)
            summary = (root / f"sql-{arm}.txt").read_text()
            sql_ns = sql_identity(summary, arm, old, new)
            require(seen.isdisjoint((ns, old, new, sql_ns)), "shared evidence")
            seen.update((ns, old, new, sql_ns))
            controls(data, arm, old, new, live)
            if live is not None:
                held = live["reset-signals-before-sql.json"]
                require(str(sql_ns) == held["Namespace"], "SQL namespace changed")
                swap_controls(data, arm, live, old)
                print(arm, "History", data["before.json"]["history"]["pid"], "->",
                      data["after.json"]["history"]["pid"], "branch", held["Branch"], "handoff_controls=6")
            try:
                sql_identity(summary.replace(f"current={new}", f"current={old}"), arm, old, new)
            except ValueError as error:
                require(str(error) == "SQL identity", "wrong SQL rejection")
            else:
                raise ValueError("accepted stale current ID")
            print(arm, ns, old, new, "point=8 prefix=7 reapplied=after base=13 reset=17 result=ready/A/B/C controls=8 sql_binding_controls=1")
        except (ValueError, KeyError, OSError) as error:
            failures.append(arm)
            print(arm, "failed", error)
    require(not failures, f"failed arms {failures}")
