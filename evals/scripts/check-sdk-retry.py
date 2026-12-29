"""Check all callback receipts and terminal events on both SDK retry arms."""
import base64
import json
import os
import uuid
import sys
from pathlib import Path


def require(ok, label):
    if not ok:
        raise ValueError(label)


def payload(data):
    item, = data["payloads"]
    return json.loads(base64.b64decode(item["data"], validate=True))


live = os.getenv("CANARY_RETRY_HISTORY") == "true"
control = os.getenv("CANARY_RETRY_CONTROL") or "swap"


def nanos(timestamp):
    return timestamp["seconds"] * 1_000_000_000 + timestamp.get("nanos", 0)


def handoff(read, run, events, peers, report):
    stem = "live/parallel-retries-"
    require(peers == read(stem+"before") and read("after") == read(stem+"after"), "manifests")
    progress = read("live/before-progress")
    require(progress == read("live/after-progress") and len(progress) == 3, "progress changed")
    for i, lane in enumerate(("failure", "timeout", "exhaust")):
        row = progress[i]
        require(row["ID"] == lane and row["Schedule"] == i+5 and row["Attempt"] == 2
                and row["Progress"] == lane+"/1" and 0 < row["Heartbeat"] < row["Due"], "checkpoint")
    released = read("released")
    for row in progress:
        scheduled, started, callback = read("start-"+row["ID"])
        require(started >= released and callback >= started, "poll barrier")
        if report:
            print(peers["history"]["impl"], row["ID"], "SQL due", row["Due"], "SDK scheduled/start", scheduled, started,
              "start minus due ns", started-row["Due"])
    proof = read(stem+"before-sql")
    require(proof == read(stem+"after-sql") and proof["Next"] == 8 and proof["Run"] == run
            and proof["Workflow"] == "parallel-retries" and proof["Branch"], "open branch")
    for stage in ("before", "after"):
        directory = stem + stage + "-open/"
        require(read(directory+run)["events"] == events[:7], "open history")
        pending = read(directory+"pending")
        require(len(pending) == 3 and {a["activity_id"] for a in pending} == {"failure", "timeout", "exhaust"}
                and all(a["attempt"] == 2 for a in pending), "pending")
        checkpoints = {row["ID"]: row for row in progress}
        for a in pending:
            row = checkpoints[a["activity_id"]]
            require(payload(a["heartbeat_details"]) == row["Progress"]
                    and nanos(a["last_heartbeat_time"]) == row["Heartbeat"]
                    and nanos(a["next_attempt_schedule_time"]) == row["Due"], "describe progress")


def verify(root, override=None):
    def read(name):
        if override and name in override:
            return override[name]
        return json.loads((root / (name + ".json")).read_text())

    arm = root.name
    peers = read("before")
    roles = ("frontend", "history", "matching", "worker")
    ns = peers["frontend"]["namespace"]
    after = read("after")
    require(set(after) == set(peers) == set(roles)
            and len({p["pid"] for p in peers.values()}) == 4, "roles")
    for role, letter in zip(roles, arm, strict=True):
        p = peers[role]
        impl = "go" if letter == "g" else "rust"
        if live and role == "history" and control != "none":
            target = impl if control == "same" else ("go" if impl == "rust" else "rust")
            q = after[role]
            require(q["impl"] == target and q["path"] == os.environ[target.upper()+"_SERVER"]
                    and q["namespace"] == ns and q["pid"] > 0 and q["pid"] != p["pid"], "replacement")
        else:
            require(after[role] == p, "fixed role")
        require(p["impl"] == impl and p["pid"] > 0 and p["namespace"] == ns
                and p["path"] == os.environ[impl.upper()+"_SERVER"], "implementation")
    run = read("retry")["run"]
    events = read(run)["events"]
    require(uuid.UUID(run).int and events[0]["workflowExecutionStartedEventAttributes"]
            ["workflowType"]["name"] == ("RetryHandoff" if live else "ParallelRetries"), "identity")
    if live:
        handoff(read, run, events, peers, override is None)
    require(f"{arm} SQL run={run} events={len(events)} current=1 visibility=1 stale=rejected"
            in (root / "sql.txt").read_text().splitlines(), "SQL")
    require([int(e["eventId"]) for e in events] == list(range(1, len(events)+1)), "ids")
    for size in (3, 17):
        pages = read(f"history-pages/{size}")
        token, seen, stream = "", set(), []
        for request, response in pages:
            require(request['namespace'] == ns and request["execution"] == {"workflowId": "parallel-retries", "runId": run}
                    and request["maximumPageSize"] == size
                    and request.get("nextPageToken", "") == token and token not in seen, "cursor")
            seen.add(token)
            token = response.get("nextPageToken", "")
            stream.extend(response["history"].get("events", []))
        require(not token and stream == events and (size != 3 or len(pages) > 1), "pages")
    lanes = ["failure", "timeout", "exhaust"]
    for lane in lanes:
        require(len(list(root.glob(lane+"-*.json"))) == 3, lane)
        for n in range(1, 4):
            prior = f"{lane}/{n-1}" if n > 1 else ""
            require(read(f"{lane}-{n}") == [run, lane, prior, f"{lane}/{n}"], "progress")
    scheduled, starts, ended = {}, {}, set()
    for event in events:
        kind = event["eventType"].removeprefix("EVENT_TYPE_ACTIVITY_TASK_")
        if kind == event["eventType"]:
            continue
        eid = event["eventId"]
        if kind == "SCHEDULED":
            a = event["activityTaskScheduledEventAttributes"]
            require(a["activityType"]["name"] == "RetryProgress" and a["retryPolicy"]["maximumAttempts"] == 3
                    and a["heartbeatTimeout"] == "3s", "options")
            scheduled[eid] = a["activityId"]
        elif kind == "STARTED":
            a = event["activityTaskStartedEventAttributes"]
            lane = scheduled[a["scheduledEventId"]]
            require(len(scheduled) == 3 and lane not in starts and a["attempt"] == 3, "final attempt")
            last = a["lastFailure"]
            if lane == "failure":
                require(last["applicationFailureInfo"]["type"] == "RetryProbe" and last["message"] == "failure/2", "failure")
            else:
                require(last["timeoutFailureInfo"]["timeoutType"] == "TIMEOUT_TYPE_HEARTBEAT", "timeout")
            starts[lane] = eid
        else:
            require(kind in ("COMPLETED", "TIMED_OUT"), kind)
            a = event["activityTask" + kind.title().replace("_", "") + "EventAttributes"]
            lane = scheduled[a["scheduledEventId"]]
            require(lane not in ended and starts[lane] == a["startedEventId"], "link")
            require((kind == "TIMED_OUT") == (lane == "exhaust"), "terminal")
            if lane == "exhaust":
                details = a["failure"]["timeoutFailureInfo"]
                require(a["retryState"] == "RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED"
                        and details["timeoutType"] == "TIMEOUT_TYPE_HEARTBEAT"
                        and payload(details["lastHeartbeatDetails"]) == "exhaust/3", "exhaustion")
            else:
                require(payload(a["result"]) == lane + "/2", "activity result")
            ended.add(lane)
    require(list(scheduled.values()) == lanes and ended == set(lanes), "lanes")
    require(events[-1]["eventType"] == "EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED"
            and payload(events[-1]["workflowExecutionCompletedEventAttributes"]["result"]) == read("outcomes") == ["failure/2", "timeout/2", "exhaust/3"], "results")
    return run


def controls(root):
    def reject(name, change, label):
        data = json.loads((root / (name + ".json")).read_text())
        change(data)
        try:
            verify(root, {name: data})
        except ValueError as error:
            if str(error) == label:
                return
            raise
        raise ValueError("accepted mutation " + label)

    reject("timeout-3", lambda row: row.__setitem__(2, "failure/2"), "progress")
    reject("history-pages/3", lambda pages: pages[1][0].update(nextPageToken=""), "cursor")
    reject("outcomes", lambda result: result.pop(), "results")
    if live:
        reject("live/after-progress", lambda rows: rows[0].update(Progress="timeout/1"), "progress changed")
        reject("live/parallel-retries-after-open/pending",
               lambda rows: rows[0]["last_heartbeat_time"].update(seconds=0), "describe progress")
        reject("live/parallel-retries-after-sql", lambda proof: proof.update(Next=9), "open branch")
    reject("after", lambda peers: peers.pop("matching"), "roles")


runs = set()
for arm in ("gggg", "grgg" if live else "rrrr"):
    root = Path(sys.argv[1]) / arm
    run = verify(root)
    require(run not in runs, "reused run")
    runs.add(run)
    controls(root)
    print(arm, run, "nine callbacks, three durable outcomes and", 7 if live else 4, "negative controls verified")
