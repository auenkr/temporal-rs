"""Verify individual History import fork traces, including stale publication."""
import re
import sys
from pathlib import Path


VERSIONS = {
    "third-fork": 31,
    "stale-third": 31,
    "sibling": 21,
    "nested": 21,
    "divergent": 11,
    "mixed": 11,
}


def verify(mode, trace):
    version = VERSIONS[mode]

    def count(marker, expected=1):
        actual = trace.count(marker)
        if actual != expected:
            raise ValueError(f"{mode}: expected {expected} occurrences of {marker!r}, got {actual}")

    count("--- PASS: TestHistoryImport ")
    count("mixed rejections preserved")
    count("exact cold nodes [1 3 4 5]")
    count("divergent cold current=", int(mode != "mixed"))
    count("nested cold middle=", int(mode == "nested"))
    count("sibling cold middle=", int(mode in ("sibling", "third-fork", "stale-third")))
    count("sibling lease overlap OK+AlreadyExists unchanged seven nodes", int(mode == "sibling"))
    count("third fork cold four branches verified with eight nodes", int(mode == "third-fork"))
    count("stale third fork cold four logical five physical verified", int(mode == "stale-third"))
    count("superseded finalize AlreadyExists unchanged replacement verified", int(mode == "stale-third"))
    count("mixed cold versions")
    if not re.search(rf"mixed cold versions .* rows 6\|{version}\|{version}$", trace, re.M):
        raise ValueError(f"{mode}: wrong cold SQL versions")


def retained(log):
    # The pinned producer runs the six modes in VERSIONS order. Exclude the
    # shell's subsequent grep echoes, which repeat some successful markers.
    blocks = re.findall(r"^=== RUN   TestHistoryImport\n.*?^--- PASS: TestHistoryImport .*?$",
                        log, re.M | re.S)
    for mode, block in zip(VERSIONS, blocks[:len(VERSIONS)], strict=True):
        verify(mode, block)
        print(f"verified retained {mode}")
        mutations = [block.replace("rows 6|", "rows 7|"), block + "\nexact cold nodes [1 3 4 5]"]
        if mode == "stale-third":
            mutations.append(block.replace("superseded finalize", "missing"))
        if mode in ("nested", "sibling", "third-fork"):
            mutations.append(block.replace("cold middle=", "missing="))
        for changed in mutations:
            try:
                verify(mode, changed)
            except ValueError:
                continue
            raise ValueError(f"{mode}: accepted altered evidence")


if __name__ == "__main__":
    source = Path(sys.argv[1])
    if source.is_dir():
        for name in VERSIONS:
            verify(name, (source / f"{name}.log").read_text())
            print(f"verified {name}")
    else:
        retained(re.sub(r"^\d{4}-\S+Z ", "", source.read_text(), flags=re.M))
