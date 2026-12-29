"""Compare four check-retry-clock.py outputs, in default none/same/swap then stamped swap order."""
import argparse
import json
from pathlib import Path


def compare(path, mode, stamp):
    rows = json.loads(path.read_text())
    lanes = {"failure": 5, "timeout": 6, "exhaust": 7}
    expected = {(arm, lane) for arm in ("gggg", "grgg") for lane in lanes}
    pairs = {(r["arm"], r["lane"]): r for r in rows}
    if len(rows) != len(expected) or pairs.keys() != expected:
        raise ValueError(f"{path} requires exactly two complete arms")
    errors = []
    for arm in ("gggg", "grgg"):
        runs = {pairs[arm, lane]["run"] for lane in lanes}
        if len(runs) != 1 or not all(runs):
            raise ValueError(f"{path} inconsistent run in {arm}")
    for lane, event in lanes.items():
        outcomes = []
        for arm in ("gggg", "grgg"):
            row = pairs[arm, lane]
            label = f"{mode} stamp={stamp} {lane} {arm}"
            delta = row["start"] - row["due"]
            reused = row["clock"] == row["first_clock"]
            if (row["mode"] != mode or row["event"] != event
                    or row["stamp"] != str(stamp) or row["delta_ns"] != delta
                    or row["same_task"] != (reused and stamp == 0)):
                raise ValueError(f"{label} inconsistent clock evidence")
            kind = row["kind"]
            print(label, kind, f"reused_clock={reused}", f"delta_ns={delta}")
            outcomes.append((kind, reused, delta < 0))
            if kind != "retry" or reused or delta < 0:
                errors.append(f"{label} expected a fresh retry at or after due")
        if outcomes[0] != outcomes[1]:
            errors.append(f"{mode} stamp={stamp} {lane} Go/Rust outcome mismatch")
    return errors


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("none", "same", "swap", "stamped_swap"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    errors = []
    for mode in ("none", "same", "swap"):
        errors.extend(compare(getattr(args, mode), mode, 0))
    errors.extend(compare(args.stamped_swap, "swap", 1))
    if errors:
        raise SystemExit("\n".join(errors))
