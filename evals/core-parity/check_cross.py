"""Check direct CHASM calls around both sequential History replacements."""
import json
import sys
from collections import Counter
from pathlib import Path

root = Path(sys.argv[1])
expected = {
    "seed": dict(StartActivityExecution=3, DescribeActivityExecution=3,
                 PauseActivityExecution=1, UpdateActivityExecutionOptions=3,
                 CreateSchedule=2, PatchSchedule=1, DeleteSchedule=1, DescribeSchedule=2),
    "takeover": dict(DescribeActivityExecution=5, PauseActivityExecution=1,
                     UnpauseActivityExecution=1, UpdateActivityExecutionOptions=2,
                     PatchSchedule=4, DescribeSchedule=6),
    "return": dict(DescribeActivityExecution=3, PatchSchedule=1, DescribeSchedule=3),
}
for original, other in (("go", "rust"), ("rust", "go")):
    calls = [json.loads(line) for line in (root / f"{original}-cross.jsonl").read_text().splitlines()]
    assert [c["phase"] for c in calls] == [
        phase for phase, counts in expected.items() for _ in range(sum(counts.values()))
    ]
    pids = set()
    for phase, owner in zip(expected, (original, other, original)):
        rows = [c for c in calls if c["phase"] == phase]
        pid, = {c["pid"] for c in rows}
        assert pid > 0 and pid not in pids
        pids.add(pid)
        for c in rows:
            assert c["owner"] == owner and c["peer"] == "127.0.0.1:7234"
            method = c["method"].split("/")[-1]
            service = "scheduler.proto.v1.SchedulerService" if method.endswith("Schedule") else "activity.proto.v1.ActivityService"
            assert c["method"] == f"/temporal.server.chasm.lib.{service}/{method}"
        methods = Counter(c["method"].split("/")[-1] for c in rows)
        assert methods == expected[phase], (owner, phase, methods)
        errors = [(c["method"].split("/")[-1], c["code"], c["message"]) for c in rows if c["code"] != "OK"]
        expected_errors = [("DescribeSchedule", "FailedPrecondition", "schedule closed")]
        if phase == "seed":
            expected_errors.append(("UpdateActivityExecutionOptions", "InvalidArgument", "invalid HeartbeatTimeout: negative duration"))
        assert errors == expected_errors, errors
        print(original, phase, owner, pid, len(rows))
