"""Strict public SDK reconciliation plus fixed-cadence and drain evidence."""
import copy
import os
import runpy
import sys
from datetime import datetime
from pathlib import Path

sdk = runpy.run_path(str(Path(__file__).with_name("check-sdk-canary.py")))
load, require = sdk["load"], sdk["require"]
count = 120


def check(ledger, samples, intervals):
    require(len(ledger) == count, "incomplete ledger")
    for i, row in enumerate(ledger):
        require(row["ID"] == f"canary-{i+1:02}" and row["Due"] == 1000*i, "wrong slot")
        require(row["Due"] <= row["Start"] < row["Due"] + 500, "missed cadence")
        require(not row["Error"] and row["End"] > row["Start"], "failed round")
    require(len(samples) >= 3 and samples[0][0] >= max(r["End"] for r in ledger), "early drain")
    for i, (time, workflow, activity) in enumerate(samples):
        require(workflow >= 0 and activity >= 0, "invalid backlog")
        require(i == 0 or time >= samples[i-1][0] + 500, "duplicate sample")
    require(all(s[1:] == [0, 0] for s in samples[-3:]), "residual backlog")
    require(len(intervals) == count and all(a < b for a, b in intervals), "root times")
    peak = max(sum(a <= start < b for a, b in intervals) for start, _ in intervals)
    require(peak > 1, "no overlapping root executions")
    return peak


def verify_pages(pages, ns, expected):
    require(len(pages) >= 4, "short visibility traversal")
    token, seen, rows = "", set(), []
    for i, (req, resp) in enumerate(pages):
        require(req["namespace"] == ns and req["pageSize"] == 100
                and req.get("nextPageToken", "") == token, "wrong visibility request")
        batch = resp["executions"]
        require(0 < len(batch) <= 100, "invalid page length")
        rows.extend(batch)
        token = resp.get("nextPageToken", "")
        require(bool(token) == (i + 1 < len(pages)) and token not in seen, "invalid cursor")
        seen.add(token)
    require(rows == expected, "visibility page contents differ")


root = Path(sys.argv[1])
require(not os.path.samefile(os.environ["GO_SERVER"], os.environ["RUST_SERVER"]), "same binary")
require({p.name for p in root.iterdir() if p.is_dir()} == {"gggg", "rrrr"}, "wrong arms")
ids, namespaces = set(), set()
for arm in ("gggg", "rrrr"):
    directory = root / arm
    data = sdk["read"](directory)
    runs = sdk["validate"](data, arm, count=count)
    sdk["controls"](data, arm, count=count)
    ns = data["before.json"]["frontend"]["namespace"]
    require(ns.startswith("evals-canary-") and ns not in namespaces, "shared namespace")
    namespaces.add(ns)
    require(ids.isdisjoint(runs), "duplicate run across arms")
    ids.update(runs)
    ledger = load(directory / "soak/ledger.json")
    samples = load(directory / "soak/drain.json")
    intervals = [(datetime.fromisoformat(r["startTime"]), datetime.fromisoformat(r["closeTime"]))
                 for r in data["visibility.json"]["executions"]
                 if r["status"] == "WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW"]
    peak = check(ledger, samples, intervals)
    pages = load(directory / "soak/pages.json")
    rows = data["visibility.json"]["executions"]
    verify_pages(pages, ns, rows)
    for mutate in (lambda p: p.pop(), lambda p: p[1][0].update(nextPageToken="wrong"),
                   lambda p: p[-1][1].update(nextPageToken="extra"),
                   lambda p: p[-1][1]["executions"].__setitem__(0, p[0][1]["executions"][0])):
        bad = copy.deepcopy(pages)
        mutate(bad)
        try:
            verify_pages(bad, ns, rows)
        except ValueError:
            continue
        raise ValueError("accepted invalid visibility traversal")
    print(arm, "visibility page sizes", [len(resp["executions"]) for _, resp in pages])
    for mutate in (lambda l, s, t: l.pop(), lambda l, s, t: l[0].update(Start=500),
                   lambda l, s, t: l[1].update(Error="failed"),
                   lambda l, s, t: s[-1].__setitem__(1, 1),
                   lambda l, s, t: s[-1].__setitem__(2, 1),
                   lambda l, s, t: s.clear(), lambda l, s, t: t.clear()):
        bad = copy.deepcopy((ledger, samples, intervals))
        mutate(*bad)
        try:
            check(*bad)
        except ValueError:
            continue
        raise ValueError("accepted invalid soak evidence")
    outcomes = sdk["outcomes"](data, runs)
    if arm == "gggg":
        baseline = outcomes
    else:
        require(outcomes == baseline, "application outcomes differ")
    print(arm, "closed", len(runs), "peak open roots", peak, "max launch lag ms",
          max(r["Start"] - r["Due"] for r in ledger), "drain samples", samples[-3:])
require(len(ids) == 720, "wrong total")
print("720 distinct closed runs and 50 rejection controls passed")
