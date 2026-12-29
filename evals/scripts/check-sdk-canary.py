"""Reconcile public SDK outcomes, raw histories, visibility and process identities."""
import copy
import itertools
import json
import os
import sys
import uuid
from pathlib import Path

ROLES = ("frontend", "history", "matching", "worker")
ARMS = ["".join(bits) for bits in itertools.product("gr", repeat=4)]


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def unique(pairs):
    row = {}
    for key, value in pairs:
        require(key not in row, f"duplicate JSON field {key}")
        row[key] = value
    return row


def load(path):
    return json.loads(path.read_text(), object_pairs_hook=unique)


def read(directory):
    return {p.name: load(p) for p in directory.iterdir() if p.suffix in (".result", ".json")}


def validate(data, arm, replaced=None, *, count=3, long_history=False, growing=False):
    plan = [f"canary-{n:02}" for n in range(1, count + 1)]
    require(data["plan.json"] == plan, "unexpected plan")
    services = data["before.json"]
    if replaced is None:
        require(services == data["after.json"], "service replacement")
    else:
        rust_history = growing and long_history and replaced == "frontend" and arm == "grgg"
        rust_frontend = growing and long_history and replaced == "history" and arm in ("rggg", "rrgg")
        require(replaced in ROLES and (arm == "gggg" or rust_history or rust_frontend), "invalid live arm")
        after = data["after.json"]
        require(after[replaced]["pid"] != services[replaced]["pid"], "missing rollback")
        restored = dict(after[replaced], pid=services[replaced]["pid"])
        require(services == {**after, replaced: restored}, "unexpected peer replacement")
    require(set(services) == {"frontend", "history", "matching", "worker"}, "service set")
    require(len({p["pid"] for p in services.values()}) == 4, "shared process")
    require(len({p["namespace"] for p in services.values()}) == 1, "namespace mismatch")
    for role, code in zip(ROLES, arm, strict=True):
        proc = services[role]
        impl = {"g": "go", "r": "rust"}[code]
        require(proc["impl"] == impl and proc["path"] == os.environ[impl.upper() + "_SERVER"]
                and type(proc["pid"]) is int and proc["pid"] > 0, f"{role} fallback")
    expected = {}
    for root in plan:
        name, first, child, last, query, result = data[root + ".result"]
        require(name == root and query == "waiting/" + root, "signal/query")
        require(result == root + "/attempt-2/child/continued", "result")
        for run, wid, kind, status in [(first, root, "Root", "CONTINUED_AS_NEW"),
                                       (child, root + "-child", "Child", "COMPLETED"),
                                       (last, root, "Root", "COMPLETED")]:
            require(str(uuid.UUID(run)) == run and run not in expected, "duplicate run")
            expected[run] = (wid, kind, "WORKFLOW_EXECUTION_STATUS_" + status)
            events = data[run + ".json"]["events"]
            require([e["eventId"] for e in events] == [str(n + 1) for n in range(len(events))],
                    "history gap")
            types = [e["eventType"] for e in events]

            def one(event):
                code = "EVENT_TYPE_" + event
                require(types.count(code) == 1, f"{run} expected one {code}")
                return events[types.index(code)]

            require(types[-1] == "EVENT_TYPE_WORKFLOW_EXECUTION_" + status, "terminal event")
            require(not any(t.endswith(("_FAILED", "_TIMED_OUT", "_CANCELED", "_TERMINATED"))
                            for t in types), "unexpected failure")
            start = one("WORKFLOW_EXECUTION_STARTED")["workflowExecutionStartedEventAttributes"]
            require(start["workflowType"]["name"] == kind and start["taskQueue"]["name"] == "sdk-canary",
                    "workflow identity")
            if run == first:
                signals = [e["workflowExecutionSignaledEventAttributes"]["signalName"]
                           for e in events if e["eventType"] == "EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED"]
                names = ["release"]
                if growing and root == "canary-01":
                    names.extend(["append-1", "append-2", "finish"])
                require(signals == names, "signal order")
                timers = 65 if long_history and root == "canary-01" else 1
                for event in ("TIMER_STARTED", "TIMER_FIRED"):
                    require(types.count("EVENT_TYPE_" + event) == timers, "wrong timer count")
                one("ACTIVITY_TASK_SCHEDULED")
                activity = one("ACTIVITY_TASK_STARTED")["activityTaskStartedEventAttributes"]
                require(activity["attempt"] == 2, "retry attempt")
                one("ACTIVITY_TASK_COMPLETED")
                for step in ("Started", "Completed"):
                    event = one("CHILD_WORKFLOW_EXECUTION_" + step.upper())
                    link = event["childWorkflowExecution" + step + "EventAttributes"]["workflowExecution"]
                    require(link == {"workflowId": root + "-child", "runId": child}, "child link")
                attrs = events[-1]["workflowExecutionContinuedAsNewEventAttributes"]
                require(attrs["newExecutionRunId"] == last, "continuation link")
            elif run == child:
                require(start["parentWorkflowExecution"]["runId"] == first, "parent link")
            else:
                require(start["continuedExecutionRunId"] == first, "previous run")
    files = {"before.json", "after.json", "plan.json", "visibility.json"}
    files.update(root + ".result" for root in plan)
    files.update(run + ".json" for run in expected)
    require(set(data) == files, "unexpected or missing evidence")
    page = data["visibility.json"]
    require(not page.get("nextPageToken"), "incomplete visibility")
    seen = set()
    for row in page["executions"]:
        run = row["execution"]["runId"]
        require(run in expected and run not in seen, "duplicate or unknown visibility")
        require(row.get("closeTime") and row["taskQueue"] == "sdk-canary", "open or wrong queue")
        require((row["execution"]["workflowId"], row["type"]["name"], row["status"]) == expected[run],
                "wrong visibility type or status")
        seen.add(run)
    require(seen == set(expected), "missing visibility")
    return expected


def controls(data, arm, replaced=None, *, count=3, long_history=False, growing=False):
    first = data["canary-01.result"][1]
    for label, mutate in {
        "empty": lambda d: d["plan.json"].clear(),
        "missing": lambda d: d["visibility.json"]["executions"].pop(),
        "duplicate": lambda d: d["visibility.json"]["executions"].append(d["visibility.json"]["executions"][0]),
        "open": lambda d: d["visibility.json"]["executions"][0].pop("closeTime"),
        "failed": lambda d: d["visibility.json"]["executions"][0].update(status="WORKFLOW_EXECUTION_STATUS_FAILED"),
        "malformed": lambda d: d["canary-01.result"].pop(),
        "extra": lambda d: d.update({"extra.result": []}),
        "reused": lambda d: d["canary-02.result"].__setitem__(1, first),
        "history": lambda d: d[first + ".json"]["events"].pop(),
        "fallback": lambda d: [d[k]["history"].update(path="/wrong") for k in ("before.json", "after.json")],
    }.items():
        bad = copy.deepcopy(data)
        mutate(bad)
        try:
            validate(bad, arm, replaced, count=count, long_history=long_history, growing=growing)
        except (ValueError, KeyError):
            continue
        raise ValueError(f"accepted {label} evidence")
    for role in ROLES:
        bad = copy.deepcopy(data)
        other = "rust" if data["before.json"][role]["impl"] == "go" else "go"
        for stage in ("before.json", "after.json"):
            bad[stage][role].update(impl=other, path=os.environ[other.upper() + "_SERVER"])
        try:
            validate(bad, arm, replaced, count=count, long_history=long_history, growing=growing)
        except ValueError as err:
            require(str(err) == f"{role} fallback", "wrong rejection")
            continue
        raise ValueError(f"accepted fallback for {role}")


def outcomes(data, runs):
    # Task scheduling can differ between services. Compare application events
    # in order and retain every raw event in the evidence.
    return (
        [data[root + ".result"][4:] for root in data["plan.json"]],
        sorted((identity, [e["eventType"] for e in data[rid + ".json"]["events"]
                           if not e["eventType"].startswith("EVENT_TYPE_WORKFLOW_TASK_")])
               for rid, identity in runs.items()),
    )


if __name__ == "__main__":
    directory = Path(sys.argv[1])
    require({p.name for p in directory.iterdir() if p.is_dir()} == set(ARMS), "incomplete matrix")
    require(not os.path.samefile(os.environ["GO_SERVER"], os.environ["RUST_SERVER"]), "same binary")
    namespaces, ids = set(), set()
    for side in ARMS:
        evidence = read(directory / side)
        runs = validate(evidence, side)
        controls(evidence, side)
        namespace = evidence["before.json"]["frontend"]["namespace"]
        require(namespace.startswith("evals-canary-") and namespace not in namespaces, "namespace reuse")
        require(ids.isdisjoint(runs), "reused run evidence")
        namespaces.add(namespace)
        ids.update(runs)
        observed = outcomes(evidence, runs)
        if side == "gggg":
            baseline = observed
        require(observed == baseline, f"{side} differs from Go baseline: {observed} vs {baseline}")
        print(f"{side}: 3 rounds, {len(runs)} closed runs, 14 negative controls passed")
        for rid, values in runs.items():
            print(side, rid, *values)
    require(len(ids) == 144, "wrong run total")
    print("16 service combinations, 48 rounds, 144 distinct closed runs, 224 negative controls passed")
