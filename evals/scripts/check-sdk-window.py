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


def attempts(rows, run, lost=None):
    require(len({row["pid"] for row in rows}) == 1, "worker PID")
    tokens = set()
    indices = set()
    replies = {}
    for row in rows:
        token = row["token"]
        if row["kind"] == "callback":
            index = row["index"]
            require(row["run"] == run and row["id"] == f"echo-{index:03d}" and row["attempt"] == 1 and
                    index not in indices and token not in tokens and len(token) == 64, "callback entry")
            indices.add(index)
            tokens.add(token)
        else:
            require(row["kind"] == "completion" and token in tokens, "unmatched completion")
            replies.setdefault(token, []).append(row["status"])
    require(indices == set(range(250)) and set(replies) == tokens, "missing activity")
    for token, statuses in replies.items():
        if token == lost:
            require(statuses == ["Unavailable", "NotFound"], "lost reply retry")
            continue
        require(statuses[-1] == "OK" and all(s in {"Unavailable", "DeadlineExceeded", "ResourceExhausted"}
                                            for s in statuses[:-1]), "completion status")
    return sum(len(v)-1 for v in replies.values())


def submissions(rows, proof):
    release, checked = proof["release"], proof["checked"]
    require(0 < release < checked, "outage order")
    callbacks = {r["token"]: r["index"] for r in rows if r["kind"] == "callback"}
    sent = [r for r in rows if r["kind"] == "sent"]
    require({r["token"] for r in sent} == set(callbacks) and all(r["at"] >= release for r in sent),
            "payload coverage")
    offline = [r for r in sent if r["at"] < checked]
    require({callbacks[r["token"]] for r in offline} == set(range(25)), "offline window")
    require(all(r["at"] > checked for r in rows if r["kind"] == "completion" and r["status"] == "OK"),
            "early success")
    return len(sent), len(offline), len({r["token"] for r in sent if callbacks[r["token"]] < 25 and r["at"] > checked})


def lost_reply(read, rows, held, starts, events):
    ack = read("live/ack")
    target = ack["token"]
    require(read("live/activity-window-retried-sql") == held and read("live/retried-starts") == starts,
            "changed SQL after retry")
    series = [r for r in rows if r["token"] == target]
    require(ack["status"] == "OK" and series[0]["kind"] == "callback" and series[0]["index"] == 0
            and series[0]["id"] == "echo-000", "target")
    require([r["kind"] for r in series] == ["callback", "sent", "completion", "sent", "completion"],
            "automatic retry")
    require(series[1]["at"] <= ack["at"] < series[2]["at"] <= series[3]["at"] <= series[4]["at"]
            and series[2]["injected"] and series[2]["status"] == "Unavailable"
            and not series[4]["injected"] and series[4]["status"] == "NotFound", "reply order")
    require(events[30]["activityTaskCompletedEventAttributes"]["scheduledEventId"] == "5" and
            events[34]["activityTaskScheduledEventAttributes"]["activityId"] == "echo-025", "refill")
    require(not any(r.get("injected") for r in rows if r["token"] != target), "other reply lost")
    return target


def crash_proof(read, arm, run, peers, impl, held, starts, events):
    prefix = "live/activity-window"
    death = read(prefix+"-death")
    expected = {"role": "history", "pid": peers["history"]["pid"], "signal": "SIGKILL",
                "workflow": "activity-window", "run": run, "from": peers["history"]["impl"], "to": impl}

    def verify_death():
        require(death == expected, "wrong death")

    verify_death()
    reject(verify_death, "wrong death", death, "pid", 0)
    require(read(prefix+"-reaped-sql") == held and read("live/reaped-starts") == starts, "reaped SQL")
    rows = [json.loads(line) for line in (root / arm / "application/dispatch.jsonl").read_text().splitlines()]
    if submit:
        proof = read("live/offline")
        sent, offline, resent = submissions(rows, proof)
        reject(lambda: submissions(rows, proof), "offline window", proof, "checked", proof["release"]+1)
        ok = next(r for r in rows if r["kind"] == "completion" and r["status"] == "OK")
        reject(lambda: submissions(rows, proof), "early success", ok, "at", proof["release"])
        print(arm, "offline unique=25 payloads", offline, "total sends", sent, "extra sends", sent-250,
              "initial tokens sent again after SQL", resent)
        rows = [r for r in rows if r["kind"] != "sent"]
    target = None
    if loss:
        target = lost_reply(read, rows, held, starts, events)
        final = [r for r in rows if r["token"] == target][-1]
        reject(lambda: lost_reply(read, rows, held, starts, events), "reply order", final, "status", "OK")
        rows = [r for r in rows if r["kind"] != "sent"]
        print(arm, "echo-000 committed OK, injected Unavailable, SDK retry NotFound")
    retries = attempts(rows, run, target)
    reject(lambda: attempts(rows, run, target), "callback entry", rows[0], "attempt", 2)
    duplicate = rows + [rows[0]]
    try:
        attempts(duplicate, run, target)
    except ValueError as exc:
        require(str(exc) == "callback entry", "wrong duplicate control")
    else:
        raise ValueError("accepted callback duplicate")
    # A transient reply followed by success can repeat the completion RPC,
    # while the history still requires exactly one completion per schedule.
    i = next(i for i, r in enumerate(rows) if r["kind"] == "completion" and r["token"] != target)
    retry = rows[:i] + [dict(rows[i], status="Unavailable")] + rows[i:]
    require(attempts(retry, run, target) == retries+1, "RPC retry control")
    completed = [e for e in events if "activityTaskCompletedEventAttributes" in e]
    reject(lambda: window(events), "completion link", completed[1], "activityTaskCompletedEventAttributes",
           completed[0]["activityTaskCompletedEventAttributes"])
    print(arm, "SIGKILL", death["pid"], "callbacks=250 durable=250 observed RPC retries", retries)


def handoff(read, arm, run, peers, events):
    prefix = "live/activity-window"
    after = read("after")
    pid = after["history"]["pid"]
    impl = "rust" if arm == "gggg" else "go"
    replacement = dict(peers["history"], pid=pid, impl=impl, path=os.environ[impl.upper()+"_SERVER"])
    require(pid > 0 and pid not in {p["pid"] for p in peers.values()} and
            after == dict(peers, history=replacement) and read(prefix+"-before") == peers and
            read(prefix+"-after") == after, "History replacement")
    stage = "submitted" if submit else "after"
    length = 35 if loss else 29
    offset = int(loss)
    require(read(prefix+"-before-open/"+run)["events"] == events[:length], "held prefix")
    if not submit:
        require(read(prefix+"-after-open/"+run)["events"] == events[:length], "restored prefix")
    held = read(prefix+"-before-sql")
    require(held == read(prefix+"-"+stage+"-sql") and held["Next"] == length+1 and held["Run"] == run and
            held["Workflow"] == "activity-window" and uuid.UUID(held["Branch"]).int and
            f'branch={held["Branch"]} pending=25/25/0' in (root / arm / "sql.txt").read_text().splitlines(),
            "held branch")
    starts = read("live/before-starts")
    require(starts == read("live/"+stage+"-starts") and len(starts) == 25 and
            read("live/callbacks") == {f"echo-{i+offset:03d}": run for i in range(25)}, "callbacks")
    for i, start in enumerate(starts):
        schedule = 35 if loss and i == 24 else i+5+offset
        require(start["ID"] == f"echo-{i+offset:03d}" and start["Schedule"] == schedule and start["Attempt"] == 1
                and start["Started"] == -124 and start["StartNanos"] > 0 and start["Request"], "held start")
    if crash:
        crash_proof(read, arm, run, peers, impl, held, starts, events)
    print(arm, "History", peers["history"]["impl"], "->", impl, "pending=25/25/0", held["Branch"])


root = Path(sys.argv[1])
runs = set()
live = os.environ.get("CANARY_WINDOW_HISTORY") == "true"
crash = os.environ.get("CANARY_WINDOW_CRASH") == "true"
submit = os.environ.get("CANARY_WINDOW_SUBMIT") == "true"
loss = os.environ.get("CANARY_WINDOW_LOSS") == "true"
require(not loss or (crash and not submit), "invalid lost reply flags")
require(not submit or crash, "offline submission without crash")
require(not crash or live, "crash without handoff")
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
