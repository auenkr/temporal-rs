"""Match each externally submitted automatic start to its owner and persisted run."""
import json
import re
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path
from uuid import UUID

root = Path(sys.argv[1])
service = "/temporal.server.chasm.lib.scheduler.proto.v1.SchedulerService/"
callback = "/temporal.server.api.historyservice.v1.HistoryService/CompleteNexusOperationChasm"
for first in ("go", "rust"):
    def calls(name):
        return [json.loads(line) for line in (root / f"{first}-{name}.jsonl").read_text().splitlines()]

    cross, intervals = calls("cross"), calls("interval")
    trace = (root / f"{first}.trace").read_text().splitlines()
    marks = [line for line in trace if line.startswith("INTERVAL ")]
    saved, expected = {}, set()
    assert len(intervals) == 33 and len(marks) == 9
    for index, phase in enumerate(("seed", "takeover", "return")):
        owner, = {(c["owner"], c["pid"], c["peer"]) for c in cross if c["phase"] == phase}
        batch = [c for c in intervals if c["phase"] == phase]
        assert all((c["owner"], c["pid"], c["peer"]) == owner and c["code"] == "OK" for c in batch)
        want = {service + "PatchSchedule": 3, service + "DescribeSchedule": 6 if index else 3}
        want[callback if index else service + "CreateSchedule"] = 3
        assert Counter(c["method"] for c in batch) == want
        for retained in (1, 2, 3):
            done = (0, 1, retained)[index]
            line = marks.pop(0)
            prefix = f"INTERVAL {owner[0]} {phase} ticks=3 retained={retained} done={done} run="
            assert line.startswith(prefix), line
            run, raw = line.removeprefix(prefix).split(" targets=map[")
            UUID(run)
            pairs = [entry.rsplit(":", 1) for entry in raw.removesuffix("]").split()]
            targets = dict(pairs)
            assert len(pairs) == len(targets) == min(done + 1, retained)
            previous, known = saved.get(retained, (run, {}))
            assert run == previous and known.items() <= targets.items()
            times = []
            for wid, rid in sorted(targets.items()):
                schedule, when = wid.split("-target-")
                UUID(schedule)
                UUID(rid)
                times.append(datetime.fromisoformat(when).timestamp())
                if owner[0] == "rust" and wid not in known:
                    expected.add((owner[1], wid, rid))
            assert all(t % 5 == 0 and t == times[0] + 5 * i for i, t in enumerate(times))
            saved[retained] = run, targets
    assert len({run for run, _ in saved.values()}) == 3
    assert len({rid for _, targets in saved.values() for rid in targets.values()}) == 6
    senders = set()
    for line in trace:
        if not line.startswith("INTERVAL_RPC "):
            continue
        match = re.fullmatch(r"INTERVAL_RPC sender=(\d+) receiver=(\d+) target=(\S+) run=(\S+) changed=InvalidArgument replay=same", line)
        assert match, line
        sender, receiver, target, rid = match.groups()
        assert int(sender) > 0 and sender != receiver
        senders.add(sender)
        expected.remove((int(receiver), target, rid))
    assert len(senders) == 1 and not expected, expected
    print(first, "33 automatic RPCs, 6 unique targets and exact cross-process dispatches")
