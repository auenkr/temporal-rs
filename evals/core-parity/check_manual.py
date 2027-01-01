"""Verify action probes used the same History processes as the mixed handoffs."""
import json
import sys
from collections import Counter
from pathlib import Path

root = Path(sys.argv[1])
counts = {
    "seed": dict(CreateSchedule=2, PatchSchedule=3, DescribeSchedule=2, UpdateSchedule=1),
    "takeover": dict(PatchSchedule=4, UpdateSchedule=3, DescribeSchedule=4),
    "return": dict(PatchSchedule=5, UpdateSchedule=2, DescribeSchedule=4),
}
errors = {
    "seed": [],
    "takeover": [("UpdateSchedule", "FailedPrecondition", "mismatched conflict token")],
    "return": [("PatchSchedule", "FailedPrecondition", "too many concurrent backfillers")],
}
prefix = "/temporal.server.chasm.lib.scheduler.proto.v1.SchedulerService/"
for first in ("go", "rust"):
    calls = [json.loads(line) for line in (root / f"{first}-manual.jsonl").read_text().splitlines()]
    cross = [json.loads(line) for line in (root / f"{first}-cross.jsonl").read_text().splitlines()]
    assert [c["phase"] for c in calls] == [phase for phase, by_name in counts.items() for _ in range(sum(by_name.values()))]
    for phase, want in counts.items():
        rows = [c for c in calls if c["phase"] == phase]
        owner, = {(c["owner"], c["pid"], c["peer"]) for c in cross if c["phase"] == phase}
        assert all((c["owner"], c["pid"], c["peer"]) == owner for c in rows)
        assert Counter(c["method"].removeprefix(prefix) for c in rows) == want
        assert [(c["method"].removeprefix(prefix), c["code"], c["message"]) for c in rows if c["code"] != "OK"] == errors[phase]
        print(first, phase, owner, len(rows))
