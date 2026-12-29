"""Compare independent scans. Both peers also replay each other's raw tokens."""
import json
import os
from datetime import datetime
from pathlib import Path


def checked(path):
    scans = json.loads(path.read_bytes())
    assert len(scans) == 3
    for scan, size in zip(scans, (2, 4, 3)):
        assert scan["Size"] == size
        ids = [] if size == 3 else ["run-5", "run-6", "run-4", "run-3", "run-2", "run-1"]
        assert scan["Count"] == len(ids)
        assert len(scan["Pages"]) == len(ids) // size + 1
        previous = ""
        clock = None
        for i, page in enumerate(scan["Pages"]):
            assert page.pop("Input") == previous
            assert page["IDs"] == ids[i * size : (i + 1) * size]
            previous = page["Output"]
            assert bool(previous) == (len(page["IDs"]) == size)
            if previous:
                token = json.loads(previous)
                assert token["RunID"] == page["IDs"][-1]
                timestamp = token.pop("QueryTime")
                assert datetime.fromisoformat(timestamp).tzinfo is not None
                if clock is None:
                    clock = timestamp
                assert timestamp == clock
                page["Output"] = token
        assert previous == ""
    return scans


results = Path(os.environ["RESULTS"])
assert checked(results / "go.json") == checked(results / "rust.json")
print("Three scans and four continuation reads in each direction passed")
