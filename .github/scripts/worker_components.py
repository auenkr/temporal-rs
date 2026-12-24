"""One merge-base and dependency walk for all component checks on worker pushes."""
import os
import re
from pathlib import Path

import affected

WORKFLOWS = {
    "worker": ".github/workflows/worker-compat.yml",
    "matching": ".github/workflows/matching.yml",
    "validation": ".github/workflows/validation.yml",
    "membership": ".github/workflows/membership-interop.yml",
    "persistence": ".github/workflows/persistence.yml",
    "common": ".github/workflows/common-compat.yml",
}
SELECTOR = ".github/workflows/worker-components.yml"


def select(base, head, components):
    everything, reasons, _, _ = affected.find_affected(base, head)
    paths = set(affected.git("diff", "--name-only", "--no-renames", f"{base}...{head}").splitlines())
    if everything or paths.intersection({affected.AFFECTED, SELECTOR}):
        return dict.fromkeys(WORKFLOWS, True)
    known = affected.read_crates(head)
    if any(not set(names).issubset(known) for names in components.values()):
        return dict.fromkeys(WORKFLOWS, True)
    # A deleted or unrecognized crate has no entry in the head dependency graph.
    crate_paths = [path for path in paths if path.startswith(affected.CRATES) and not path.endswith(".md")]
    if crate_paths:
        directories = {directory for directory, _ in known.values()}
        for path in crate_paths:
            directory = path[len(affected.CRATES):].split("/", 1)[0]
            if f"{affected.CRATES}{directory}/" not in directories:
                return dict.fromkeys(WORKFLOWS, True)
    return {
        key: bool(set(components[key]).intersection(reasons))
        or workflow in paths
        or (key == "worker" and any(path.startswith("evals/") for path in paths))
        or (key == "persistence" and "evals/scripts/compare-persistence.sh" in paths)
        for key, workflow in WORKFLOWS.items()
    }


def components():
    # Use the same declarations as the independently dispatchable workflows.
    result = {}
    for key, workflow in WORKFLOWS.items():
        lines = re.findall(r"^ +crates: ([a-z0-9 -]+)$", Path(workflow).read_text(), re.M)
        if len(lines) != 1 or not lines[0].split():
            raise ValueError(f"ambiguous component declaration in {workflow}")
        result[key] = lines[0].split()
    return result


def main():
    # Any exception fails this job. The caller runs every eligible component
    # on failure, and skips only for an explicit false from a successful job.
    decisions = select("origin/main", "HEAD", components())
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        for key, run in decisions.items():
            print(f"- {key}: {'run' if run else 'unaffected'}")
            print(f"{key}={str(run).lower()}", file=output)


if __name__ == "__main__":
    main()
