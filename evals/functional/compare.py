#!/usr/bin/env python3
"""Compares two runs of Go's functional tests: compare.py GO_DIR RUST_DIR

The directories have files written by `go tool test2json`. Prints Markdown. Fails if a test fails
only with Rust, or if there is nothing to compare."""

import collections
import json
import pathlib
import sys
import tarfile


def read(directory):
    """Results by test name. A test that never ended (crash, timeout) is `unfinished`."""
    results = {}
    files = sorted(pathlib.Path(directory).rglob("*.jsonl"))
    for path in files:
        with path.open(errors="replace") as lines:
            for line in lines:
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue
                name, action = event.get("Test"), event.get("Action")
                if not name:
                    continue
                if action == "run":
                    results[name] = "unfinished"
                elif action in ("pass", "fail", "skip"):
                    results[name] = action
    return results


def leaves(results):
    """Tests without subtests, because a suite fails whenever one of its tests does."""
    parents = {name.rsplit("/", 1)[0] for name in results if "/" in name}
    return {
        name: result
        for name, result in results.items()
        # A parent that fails by itself has no failing child to show for it.
        if name not in parents
        or result in ("fail", "unfinished")
        and not any(
            other.startswith(name + "/") and value in ("fail", "unfinished")
            for other, value in results.items()
        )
    }


def sql_refusals(directory):
    """Read the original output and external service logs once, without extracting them."""
    counts = {}
    for archive in sorted(pathlib.Path(directory).rglob("*-logs.tgz")):
        group = archive.name.removesuffix("-logs.tgz")
        count = 0
        with tarfile.open(archive, "r|gz") as logs:
            for member in logs:
                if member.isfile():
                    for line in logs.extractfile(member):
                        line = line.lower()
                        if b"too many clients already" in line or b"53300" in line and (
                            b"sqlstate" in line or b"postgres" in line
                        ):
                            count += 1
        counts[group] = count
    return counts


def report_sql(go_dir, rust_dir):
    go, rust = sql_refusals(go_dir), sql_refusals(rust_dir)
    print("### PostgreSQL connection limit (log lines)\n")
    print("| Group | Go | Rust |\n|---|---|---|")
    for group in sorted(go.keys() | rust.keys()):
        print(f"| {group} | {go.get(group, 'missing')} | {rust.get(group, 'missing')} |")
    print()
    return go.keys() == rust.keys() and bool(go)


def main():
    paired_logs = report_sql(*sys.argv[1:3])
    go, rust = (leaves(read(path)) for path in sys.argv[1:3])
    bad = ("fail", "unfinished")
    suites = collections.defaultdict(lambda: [collections.Counter(), collections.Counter()])
    for side, results in enumerate((go, rust)):
        for name, result in results.items():
            suites[name.split("/")[0]][side][result] += 1
    kinds = ("pass", "fail", "unfinished", "skip")
    print("Each cell: " + " / ".join(kinds) + "\n")
    print("| Suite | Go | Rust |\n|---|---|---|")
    for suite, sides in sorted(suites.items()):
        cells = [" / ".join(str(side[kind]) for kind in kinds) for side in sides]
        print(f"| {suite} | {cells[0]} | {cells[1]} |")

    groups = {"Fails only with Rust": [], "Fails with both": [], "Fails only with Go": [],
              "Not run or skipped with one of them only": []}
    for name in sorted(go.keys() | rust.keys()):
        a, b = go.get(name, "absent"), rust.get(name, "absent")
        if b in bad:
            groups["Fails with both" if a in bad else "Fails only with Rust"].append((name, a, b))
        elif a in bad:
            groups["Fails only with Go"].append((name, a, b))
        elif a != b:
            groups["Not run or skipped with one of them only"].append((name, a, b))
    for title, tests in groups.items():
        print(f"\n### {title}: {len(tests)}\n")
        for name, a, b in tests:
            print(f"- `{name}` (Go: {a}, Rust: {b})")

    if not paired_logs:
        print("Missing or unmatched log archives.")
        return 1
    if not go or not rust:
        print("\nOne side has no results.")
        return 1
    return 1 if groups["Fails only with Rust"] else 0


sys.exit(main())
