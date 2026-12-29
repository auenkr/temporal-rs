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
    if successor:
        require(events[-1]["workflowExecutionContinuedAsNewEventAttributes"]["newExecutionRunId"]
                == successor, "wrong continuation")
    require(events == expected, "iterator mismatch")


def verify_cold(directory, data, used, ns):
    wid, run, _, successor, _, result = data["canary-01.result"]
    expected = data[run + ".json"]["events"]
    boundaries = {}
    for arm, impl in (("gggg", "go"), ("rrrr", "rust")):
        path = directory / ("cold-" + arm)
        peers = sdk["load"](path / "before.json")
        require(peers == sdk["load"](path / "after.json") and set(peers) == set(sdk["ROLES"]),
                "unstable cold cluster")
        for peer in peers.values():
            pid = peer["pid"]
            require(type(pid) is int and pid > 0 and pid not in used and
                    peer == dict(pid=pid, impl=impl, namespace=ns, path=os.environ[impl.upper() + "_SERVER"]),
                    "wrong cold process")
            used.add(pid)
        require(sdk["load"](path / "replay.json") == [wid, run, len(expected), successor, result],
                "missing cold SDK replay")
        require(sdk["load"](path / (run + ".json"))["events"] == expected, "cold iterator mismatch")
        for size in (1, 3, 17):
            pages = sdk["load"](path / "history-pages" / f"{size}.json")
            verify(pages, size, ns, run, successor, expected)
            lengths = [len(r.get("history", {}).get("events", [])) for _, r in pages]
            if impl == "go":
                boundaries[size] = lengths
            else:
                require(lengths == boundaries[size], "cold page boundaries differ from Go")
            empty = [i + 1 for i, (_, r) in enumerate(pages) if not r.get("history", {}).get("events")]
            print("cold", impl, "size", size, "pages", len(pages), "empty pages", empty)
            for node in (329, 333):
                bad = copy.deepcopy(pages)
                event = next(e for _, r in bad for e in r.get("history", {}).get("events", [])
                             if e["eventId"] == str(node))
                event["eventTime"] = "1970-01-01T00:00:00Z"
                try:
                    verify(bad, size, ns, run, successor, expected)
                except ValueError:
                    continue
                raise ValueError("accepted changed transaction event")


def verify_transfer(previous, before, after, proof, identity, target, used, role):
    require(before == previous, "changed processes before handoff")
    require(proof == identity and proof[-1], "wrong cursor at handoff")
    pid = after[role]["pid"]
    require(type(pid) is int and pid > 0 and pid not in used, "reused owner PID")
    replacement = dict(before[role], impl=target, pid=pid,
                       path=os.environ[target.upper() + "_SERVER"])
    require(after == {**before, role: replacement}, "wrong replacement or changed peer")


def verify_recovery(death, expected, recovered, settled):
    require(death == expected, "wrong History death or cursor")
    require(recovered == settled, "lost settled events after recovery")


def verify_append(records, ns, run, step, settled):
    signal = f"append-{step}"
    rid = run + "-" + signal
    original = records["original"]
    require(original == records["retry"] and original["namespace"] == ns
            and original["workflowExecution"] == {"workflowId": "canary-01", "runId": run}
            and original["signalName"] == signal and original["requestId"] == rid
            and original["identity"] == "append-fixture", "changed request")
    require(records["ended"][0] == rid and records["ended"][1], "missing failed call")
    phase, request, start, boundary, signals, nodes, waiter = records["inflight"]
    committed = 0 if split else step - 1
    require(records["stopped"] == records["inflight"] and request == rid
            and start == 329 + 4 * (step - 1) and signals == committed
            and nodes == (1 if split else committed),
            "wrong SQL signal evidence")
    if split:
        require(phase == "state-write-blocked" and waiter > 0 and boundary == start,
                "missing mutable state barrier")
    elif step == 1:
        require(phase == "node-insert-blocked" and waiter > 0 and boundary == start,
                "missing blocked insert")
    else:
        require(phase == "commit-response-held" and waiter == 0 and start < boundary <= start + 4,
                "missing committed signal")
    prior = records["prior"]
    require(start - 1 <= len(prior) <= start + 3 and prior == settled[:len(prior)]
            and (committed or len(prior) == start - 1), "wrong pre-retry prefix")
    require(records["accepted"] == [rid, start + 4, 1] and len(settled) == start + 3,
            "missing signal after retry")
    for events, count in ((prior, committed), (settled, 1)):
        matches = [e["workflowExecutionSignaledEventAttributes"] for e in events
                   if e.get("workflowExecutionSignaledEventAttributes", {}).get("signalName") == signal]
        require(len(matches) == count and all(a["input"] == original["input"] for a in matches),
                "signal multiplicity or payload")


def event_sequence(events):
    # Compare every position, including workflow tasks. IDs of separate
    # executions, worker identities and wall-clock timestamps differ.
    result = []
    for event in events:
        attrs = next(v for k, v in event.items() if k.endswith("EventAttributes"))
        links = {k: v for k, v in attrs.items()
                 if k.endswith("EventId") or k in ("timerId", "signalName", "activityId", "attempt")}
        if "signalName" in attrs:
            links["input"] = attrs["input"]
        result.append((event["eventId"], event["eventType"], links))
    return result


def open_window(directory, run, final, pages):
    prefixes = [sdk["load"](directory / "history-pages" / f"prefix-{i}" / f"{run}.json")["events"]
                for i in range(3)]
    lengths = list(map(len, prefixes))
    require(325 <= lengths[0] < lengths[1] < lengths[2] < len(final), "snapshot boundaries")
    for i, events in enumerate(prefixes):
        require(events == final[:len(events)] and
                events[-1]["eventType"] == "EVENT_TYPE_WORKFLOW_TASK_COMPLETED", "unstable prefix")
        require(sum(e["eventType"] == "EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED"
                    for e in events) == i + 1, "missing append")
    earlier = sum(len(r["history"]["events"]) for _, r in pages[:-1])
    require(earlier <= lengths[0], "early expansion")
    print(arm, "open prefixes", lengths, "last page starts", earlier + 1, "closed", len(final))
    return prefixes[-1], (lengths, earlier, len(pages))


growing = os.getenv("CANARY_OPEN_CURSOR") == "true"
rust_history = os.getenv("CANARY_RUST_HISTORY") == "true"
require(not rust_history or growing, "Rust History requires open cursor comparison")
closed_transfer = os.getenv("CANARY_CURSOR") == "true"
swap_history = os.getenv("CANARY_SWAP_HISTORY") == "true"
crash_cursor = os.getenv("CANARY_CURSOR_CRASH") == "true"
append_fault = os.getenv("CANARY_APPEND_FAULT") == "true"
split = os.getenv("CANARY_SPLIT_APPEND") == "true"
cold_read = os.getenv("CANARY_VERIFY_COLD") == "true"
require(not cold_read or split, "cold reads require split")
require(not split or append_fault, "split requires append faults")
reverse = os.getenv("CANARY_REVERSE_APPEND") == "true"
require(not (split and reverse), "split requires forward append faults")
require(not reverse or append_fault, "reverse requires append faults")
require(not append_fault or crash_cursor, "missing crash mode")
require(not crash_cursor or swap_history, "cursor death requires History swap")
require(not swap_history or (growing and not rust_history), "invalid History transfer")
role = "history" if swap_history else "frontend"
arms = ("gggg", role) if growing else (("frontend",) if closed_transfer else ("gggg", "rrrr"))
root = Path(sys.argv[1])
require(not os.path.samefile(os.environ["GO_SERVER"], os.environ["RUST_SERVER"]), "same binary")
require({p.name for p in root.iterdir() if p.is_dir()} == set(arms), "arm set")
ids, namespaces = set(), set()
for arm in arms:
    cursor = arm == role
    directory = root / arm
    data = sdk["read"](directory)
    initial = "rggg" if crash_cursor else "grgg" if rust_history else "gggg"
    if reverse:
        initial = "rrgg"
    args = (initial, role) if cursor else (arm, None)
    runs = sdk["validate"](data, *args, long_history=True, growing=growing)
    sdk["controls"](data, *args, long_history=True, growing=growing)
    previous = data["before.json"]
    used = {row["pid"] for row in previous.values()}
    transfer = 0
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
    for size in ((17,) if growing else (3, 17)):
        pages = sdk["load"](directory / "history-pages" / f"{size}.json")
        if growing:
            if rust_history or swap_history:
                sequence = event_sequence(expected)
                boundaries = [len(r["history"]["events"]) for _, r in pages]
                if arm == "gggg":
                    go_sequence, go_boundaries = sequence, boundaries
                else:
                    require(sequence == go_sequence, "different Go event sequence or links")
                    require(boundaries == go_boundaries, "different Go page lengths")
                print(arm, "history PID", previous["history"]["pid"], "page lengths", boundaries)
            expected, window = open_window(directory, run, expected, pages)
            if arm == "gggg":
                reference = window
            else:
                require(window == reference, "different Go snapshot boundaries")
        link = None if growing else successor
        verify(pages, size, ns, run, link, expected)
        if cursor:
            require(len(pages) > 5, "no rollback page")
            transfers = ((2, "go"), (5, "rust")) if reverse else ((2, "rust"), (5, "go"))
            for cut, target in transfers:
                transfer += 1
                name = f"canary-{transfer:02}"
                live = directory / "live"
                before = sdk["load"](live / (name + "-before.json"))
                after = sdk["load"](live / (name + "-after.json"))
                proof = sdk["load"](live / (name + ".resume"))
                identity = ["canary-01", run, size, cut, pages[cut][0]["nextPageToken"]]
                verify_transfer(previous, before, after, proof, identity, target, used, role)
                if crash_cursor:
                    death = sdk["load"](live / (name + "-death.json"))
                    wanted = {"pid": before[role]["pid"], "signal": "SIGKILL", "role": role,
                              "barrier": identity, "from": before[role]["impl"], "to": target}
                    path = directory / "history-pages"
                    settled = sdk["load"](path / f"prefix-{transfer}" / f"{run}.json")
                    recovered = sdk["load"](path / f"recovered-{transfer}" / f"{run}.json")
                    verify_recovery(death, wanted, recovered, settled)
                    if append_fault:
                        records = {key: sdk["load"](live / f"{name}-{key}.json")
                                   for key in ("original", "retry", "inflight", "stopped", "accepted")}
                        records["ended"] = sdk["load"](live / (name + ".ended"))
                        records["prior"] = sdk["load"](path / f"before-retry-{transfer}" / f"{run}.json")["events"]
                        verify_append(records, ns, run, transfer, settled["events"])
                        print("append", transfer, records["inflight"], "pre-retry events", len(records["prior"]))
                        for field in ("id", "commit", "duplicate", "prior"):
                            bad = copy.deepcopy(records)
                            if field == "id":
                                bad["retry"]["requestId"] = "wrong"
                            elif field == "commit":
                                bad["stopped"][4] = 2
                            elif field == "duplicate":
                                bad["accepted"][2] = 2
                            else:
                                bad["prior"].clear()
                            try:
                                verify_append(bad, ns, run, transfer, settled["events"])
                            except ValueError:
                                continue
                            raise ValueError("accepted invalid append " + field)
                    print("recovered", len(recovered["events"]), "events behind Rust Frontend",
                          before["frontend"]["pid"], "after", death["signal"])
                    for change in ({"signal": "SIGTERM"}, {"pid": after[role]["pid"]},
                                   {"barrier": identity[:-1] + ["wrong"]}, {}):
                        bad = recovered if change else {"events": recovered["events"][:-1]}
                        try:
                            verify_recovery({**death, **change}, wanted, bad, settled)
                        except ValueError:
                            continue
                        raise ValueError("accepted incorrect History recovery")
                for field in ("cursor", "pid", "peer", "impl"):
                    bad, row = copy.deepcopy(after), proof.copy()
                    if field == "cursor":
                        row[-1] = ""
                    elif field == "pid":
                        bad[role]["pid"] = before[role]["pid"]
                    elif field == "peer":
                        bad["frontend" if swap_history else "history"]["pid"] = -1
                    else:
                        bad[role]["impl"] = before[role]["impl"]
                    try:
                        verify_transfer(previous, before, bad, row, identity, target, used, role)
                    except ValueError:
                        continue
                    raise ValueError("accepted incorrect " + field)
                print(size, "page", cut, role, before[role]["pid"], "to",
                      target, after[role]["pid"], "resumed event",
                      pages[cut][1]["history"]["events"][0]["eventId"])
                previous = after
                used.add(after[role]["pid"])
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
            elif change == "link" and growing:
                bad[-1][1]["history"]["events"].pop()
            elif change == "link":
                last = [e for _, r in bad for e in r.get("history", {}).get("events", [])][-1]
                last["workflowExecutionContinuedAsNewEventAttributes"]["newExecutionRunId"] = run
            else:
                batch[0]["eventType"] = "EVENT_TYPE_UNSPECIFIED"
            try:
                verify(bad, size, ns, run, link, expected)
            except ValueError:
                continue
            raise ValueError("accepted " + change)
        print(arm, run, "requested", size, "pages", len(pages), "events", len(expected), "next", successor)
    outcomes = sdk["outcomes"](data, runs)
    if cursor:
        require(previous == data["after.json"] and len(used) == (6 if growing else 8), "missing final owner")
        if cold_read:
            verify_cold(directory, data, used, ns)
        if growing:
            require(outcomes == baseline, "open transfer outcomes differ")
    elif arm == "gggg":
        baseline = outcomes
    else:
        require(outcomes == baseline, "application event order or results differ")
require(len(ids) == 9 * len(arms), "wrong run count")
controls = 70 if append_fault else 62 if crash_cursor else 54 if growing else 48 if cursor else 64
print(len(ids), "closed runs and", controls + (12 if cold_read else 0), "public rejection controls passed")
