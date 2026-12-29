"""Join per-process Activity dispatch, Matching ingress and server start clocks."""
import json
import os
from pathlib import Path
import sys


def check(ok, message):
    if not ok:
        raise ValueError(message)


def analyze(root, mode):
    def read(path):
        return json.loads((root / (path + ".json")).read_text())

    run = read("retry")["run"]
    shard = read("live/parallel-retries-before-sql")["Shard"]
    release = read("released")
    logs = sorted(root.glob("*-history-*.log"))
    check(len(logs) == (1 if mode == "none" else 2), "History processes")
    dispatch, ingress, starts = [], [], {}
    drops = []
    polls, accepted = {}, {}
    for path in logs + list(root.glob("*-matching-go.log")):
        for line in path.read_text(errors="replace").splitlines():
            if line.startswith("STAMP_DROP "+run+" "):
                print(path.name, line)
                drops.append(line.split())
            if not line.startswith("M5_") or run not in line:
                continue
            print(path.name, line)
            fields = line.split()
            if fields[0] in ("M5_POLL", "M5_ACCEPT"):
                tag, rid, event, clock, stamp, request, *times = fields
                key = (int(event), clock, stamp)
                if tag == "M5_POLL":
                    polls[key, request] = int(times[0])
                else:
                    accepted[key, int(times[0])] = (request, int(times[1]))
                continue
            if fields[0] == "M5_ADD":
                _, rid, event, clock, stamp, sid, when = fields
                check(int(sid) == shard and rid == run, "shard")
                ingress.append(((int(event), clock, stamp), int(when)))
                continue
            tag, kind, rid, event, clock, stamp, *times = fields
            check(int(clock) > 0 and rid == run, "task clock")
            key = (int(event), clock, stamp)
            if tag == "M5_DISPATCH":
                dispatch.append((key, kind, path.name, int(times[0])))
            elif tag == "M5_STARTED":
                index = (int(event), int(kind))
                check(index not in starts, "duplicate start")
                starts[index] = (key, *map(int, times))

    check(len(starts) == 9, "expected nine starts")
    for row in read("live/before-progress"):
        lane, event, due = row["ID"], row["Schedule"], row["Due"]
        first, first_start, _ = starts[event, 1]
        key, started, scheduled = starts[event, 2]
        _, sdk_start, callback = read("start-"+lane)
        check(sdk_start == started and due == scheduled and release <= started <= callback, "server timing")
        check(any(k == first and kind == "transfer" and sent <= first_start
                  for k, kind, _, sent in dispatch), "first transfer")
        request, response = accepted[key, 2]
        poll = polls[key, request]
        check(poll <= started <= response, "Matching delivery clock")
        adds = sorted(when for k, when in ingress if k == key and when <= poll)
        candidates = [(kind, file, sent) for k, kind, file, sent in dispatch if k == key and sent <= started]
        check(adds and candidates, "no matching dispatch or ingress")
        kinds = {kind for kind, _, _ in candidates}
        check(len(kinds) == 1, "ambiguous task kind")
        kind, = kinds
        sources = sorted({file for _, file, sent in candidates if first_start < sent <= adds[-1]})
        if os.getenv("CANARY_RETRY_STAMP") == "true":
            tasks = read("live/before-retry-tasks")
            check(tasks == read("live/after-retry-tasks") and len(tasks) == 3, "timer changed")
            check(first[2] == "0" and key[2] == "1" and kind == "retry" and first[1] != key[1]
                  and int(key[1]) == tasks[str(event)] and sources == [logs[-1].name], "wrong retry timer")
            third, start3, due3 = starts[event, 3]
            check(third[2] == "2" and start3 >= due3 and any(k == third and tag == "retry"
                  and file == logs[-1].name and sent <= start3 for k, tag, file, sent in dispatch), "third stamp")
            log = (root.parent / (root.name+".log")).read_text()
            check(log.count("old token "+lane+" NotFound") == 1, "old token")
            if event == 5:
                check(any(d[2:5] == ["5", first[1], "0"] and release <= int(d[5]) < started
                          for d in drops), "missing stale Matching drop")
                check(f"injected stale Matching copy run={run} event=5 clock={first[1]} stamp=0" in log, "injection")
            print("STAMP", lane, "first", first, "retry", key, "third", third)
        record = dict(mode=mode, arm=root.name, run=run, shard=shard, lane=lane,
                      event=event, first_clock=first[1], clock=key[1], stamp=key[2],
                      same_task=first == key, kind=kind, dispatch_after_start=sources,
                      adds=adds, request=request, poll=poll, response=response, release=release, start=started, due=due, delta_ns=started-due)
        print("WINNER", json.dumps(record))
        yield record


mode = os.environ["CANARY_RETRY_CONTROL"]
base = Path(sys.argv[1])
rows = [row for arm in ("gggg", "grgg") for row in analyze(base/arm, mode)]
check(len(rows) == 6, "incomplete arms")
(base/"clocks.json").write_text(json.dumps(rows, indent=2))
