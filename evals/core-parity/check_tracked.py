"""Require exact mixed-owner RPCs, release order and stable target identities."""
import json
import re
import sys
from collections import Counter
from pathlib import Path
from uuid import UUID

root = Path(sys.argv[1])
prefix = "/temporal.server.chasm.lib.scheduler.proto.v1.SchedulerService/"
completion = "/temporal.server.api.historyservice.v1.HistoryService/CompleteNexusOperationChasm"
counts = {
    "seed": dict(CreateSchedule=4, PatchSchedule=4, DescribeSchedule=4),
    "takeover": dict(PatchSchedule=4, DescribeSchedule=8, CompleteNexusOperationChasm=4),
    "return": dict(PatchSchedule=4, DescribeSchedule=7, CompleteNexusOperationChasm=3),
}

for first in ("go", "rust"):
    def rows(name):
        return [json.loads(line) for line in (root / f"{first}-{name}.jsonl").read_text().splitlines()]

    calls, cross = rows("tracked"), rows("cross")
    assert [c["phase"] for c in calls] == [p for p, want in counts.items() for _ in range(sum(want.values()))]
    trace = (root / f"{first}.trace").read_text().splitlines()
    markers = [line for line in trace if line.startswith("TRACKED ")]
    cursors = [line for line in trace if line.startswith("CURSOR ")]
    assert len(markers) == 12 and len(cursors) == 1
    saved = {}
    for index, (phase, want) in enumerate(counts.items()):
        owner, = {(c["owner"], c["pid"], c["peer"]) for c in cross if c["phase"] == phase}
        batch = [c for c in calls if c["phase"] == phase]
        assert all((c["owner"], c["pid"], c["peer"]) == owner and c["code"] == "OK" for c in batch)
        assert Counter(c["method"] for c in batch) == {
            (completion if name == "CompleteNexusOperationChasm" else prefix + name): n for name, n in want.items()
        }
        for hours, retain in [(3, 1), (3, 2), (3, 3), (1001, 1)]:
            done = (0, 1, retain)[index]
            line = markers.pop(0)
            head = f"TRACKED {owner[0]} {phase} hours={hours} retained={retain} done={done} run="
            assert line.startswith(head), line
            run, entries = line.removeprefix(head).split(" targets=map[")
            UUID(run)
            pairs = [item.rsplit(":", 1) for item in entries.removesuffix("]").split()]
            targets = dict(pairs)
            assert len(targets) == len(pairs) == len(set(targets.values())) == min(done + 1, retain)
            for wid, rid in pairs:
                UUID(wid.split("-target-")[0])
                UUID(rid)
            key = (hours, retain)
            old_run, old = saved.get(key, (run, {}))
            assert run == old_run and old.items() <= targets.items()
            saved[key] = run, targets
        print(first, phase, owner, len(batch))
    assert len({v[0] for v in saved.values()}) == 4
    assert len({rid for _, targets in saved.values() for rid in targets.values()}) == 7
    run = saved[1001, 1][0]
    match = re.fullmatch(rf"CURSOR {first} run={run} id=([a-f0-9-]+) attempt=1 stamp=2 consumed=450", cursors[0])
    assert match
    UUID(match[1])
