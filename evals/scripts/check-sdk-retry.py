"""Check all callback receipts and terminal events on both SDK retry arms."""
import json
import sys
from pathlib import Path


def require(ok, label):
    if not ok:
        raise ValueError(label)


def verify(root):
    def read(name):
        return json.loads((root / (name + ".json")).read_text())

    run = read("retry")["run"]
    events = read(run)["events"]
    require([int(e["eventId"]) for e in events] == list(range(1, len(events)+1)), "ids")
    for size in (3, 17):
        pages = read(f"history-pages/{size}")
        token, seen, stream = "", set(), []
        for request, response in pages:
            require(request["execution"] == {"workflowId": "parallel-retries", "runId": run}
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
            ended.add(lane)
    require(list(scheduled.values()) == lanes and ended == set(lanes), "lanes")
    require(events[-1]["eventType"] == "EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED"
            and read("outcomes") == ["failure/2", "timeout/2", "exhaust/3"], "results")
    print(root, run, "nine callbacks and three durable outcomes verified")


for arm in ("gggg", "rrrr"):
    verify(Path(sys.argv[1]) / arm)
