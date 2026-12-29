#!/usr/bin/env python3
"""Decides what CI has to check: everything, or only what a branch changes compared with main.

Usage: affected.py [<base> [<head>]]. Without a base, everything. Prints the reasons and writes to
$GITHUB_OUTPUT:
  packages  Cargo arguments that select the affected crates and their dependents; empty if none
  proto     whether to compare the protobuf encodings with Go
  evals     whether to run the evals
  component whether to run a workflow that tests only the crates in $COMPONENT_CRATES. Also true if
            the workflow file itself changed, which $COMPONENT_WORKFLOW names like github.workflow_ref

Compares with the merge base rather than with the previous push: otherwise a small push would replace
the failed run of the push before it with a green one that checked less.
"""

import os
import subprocess
import sys
import tomllib

CRATES = "rust/crates/"
SERVER = "temporal-server"
PROTO = "temporal-proto"
AFFECTED = ".github/workflows/affected.yml"
EVALS = (".github/workflows/evals.yml", ".github/workflows/evals-matrix.yml")
DEPENDENCY_KINDS = ("dependencies", "dev-dependencies", "build-dependencies")


def git(*args):
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def read_toml(commit, path):
    return tomllib.loads(git("show", f"{commit}:{path}"))


def read_crates(commit):
    """Maps the name of each workspace crate to its directory and manifest."""
    crates = {}
    for path in git("ls-tree", "-r", "--name-only", commit, CRATES).splitlines():
        if path.count("/") == 3 and path.endswith("/Cargo.toml"):
            manifest = read_toml(commit, path)
            crates[manifest["package"]["name"]] = (path.removesuffix("Cargo.toml"), manifest)
    return crates


def dependencies(manifest):
    """The names under which a manifest lists dependencies, with their settings."""
    for scope in [manifest, *manifest.get("target", {}).values()]:
        for kind in DEPENDENCY_KINDS:
            yield from scope.get(kind, {}).items()


def with_dependents(names, crates):
    result, queue = set(), list(names)
    while queue:
        name = queue.pop()
        if name in result:
            continue
        result.add(name)
        for other, (_, manifest) in crates.items():
            for alias, spec in dependencies(manifest):
                if name in (alias, spec.get("package") if isinstance(spec, dict) else None):
                    queue.append(other)
    return result


def locked_packages(lock, crate):
    """The entries of Cargo.lock that a crate is built from."""
    by_name = {}
    for package in lock["package"]:
        by_name.setdefault(package["name"], []).append(package)
    found, queue = {}, [crate]
    while queue:
        name, _, version = queue.pop().partition(" ")
        for package in by_name.get(name, []):
            key = (name, package["version"])
            if key in found or (version and version.split(" ")[0] != package["version"]):
                continue
            found[key] = package
            queue += package.get("dependencies", [])
    return found


def changed_shared_dependencies(old, new):
    """Entries of [workspace.dependencies] that differ, or None if anything else does."""
    before = old["workspace"].pop("dependencies", {})
    after = new["workspace"].pop("dependencies", {})
    if old != new:
        return None
    return {name for name in before.keys() | after.keys() if before.get(name) != after.get(name)}


def find_affected(base, head):
    """Returns (reason to check everything, reasons by crate, proto, evals)."""
    merge_base = git("merge-base", base, head).strip()
    crates = read_crates(head)
    changed = {}
    proto = evals = False
    for path in git("diff", "--name-only", "--no-renames", merge_base, head).splitlines():
        if path.startswith("doc/") or path.endswith(".md"):
            continue
        if path.startswith("evals/"):
            proto = evals = True
        elif path in EVALS:
            evals = True
        elif path.startswith(".github/workflows/") and path != ".github/workflows/ci.yml":
            continue
        elif path == "rust/Cargo.lock":
            old, new = read_toml(merge_base, path), read_toml(head, path)
            for name in crates:
                if locked_packages(old, name) != locked_packages(new, name):
                    changed.setdefault(name, path)
        elif path == "rust/Cargo.toml":
            shared = changed_shared_dependencies(read_toml(merge_base, path), read_toml(head, path))
            if shared is None:
                return path, {}, True, True
            for name, (_, manifest) in crates.items():
                if any(alias in shared for alias, _ in dependencies(manifest)):
                    changed.setdefault(name, path)
        elif path.startswith(CRATES):
            for name, (directory, _) in crates.items():
                if path.startswith(directory):
                    changed.setdefault(name, path)
        else:
            return path, {}, True, True
    affected = with_dependents(changed, crates)
    reasons = {name: changed.get(name, "depends on one of the others") for name in affected}
    return None, reasons, proto or PROTO in affected, evals or SERVER in affected


def component_changed(base, head, reasons):
    """Whether the result of the workflow for one component can differ from the one on main."""
    if not set(os.environ.get("COMPONENT_CRATES", "").split()).isdisjoint(reasons):
        return True
    workflow = os.environ.get("COMPONENT_WORKFLOW", "").partition("@")[0]
    if workflow.endswith("/persistence.yml") and git(
        "diff", "--name-only", f"{base}...{head}", "--", "evals/scripts/compare-persistence.sh"
    ):
        return True
    paths = git("diff", "--name-only", "--no-renames", f"{base}...{head}").splitlines()
    if workflow.endswith("/worker-compat.yml") and any(path.startswith("evals/") for path in paths):
        return True
    return AFFECTED in paths or any(workflow.endswith(f"/{path}") for path in paths)


def main():
    everything, reasons, proto, evals = "this run is not limited to changes", {}, True, True
    component = True
    if len(sys.argv) > 1:
        head = sys.argv[2] if len(sys.argv) > 2 else "HEAD"
        everything, reasons, proto, evals = find_affected(sys.argv[1], head)
        component = bool(everything) or component_changed(sys.argv[1], head, reasons)
    if everything:
        packages = "--workspace"
        print(f"All crates: {everything}")
    else:
        packages = " ".join(f"--package {name}" for name in sorted(reasons))
        print(f"Affected crates: {len(reasons)}. All others are NOT checked by this run.")
        for name in sorted(reasons):
            print(f"- {name}: {reasons[name]}")
    if "COMPONENT_CRATES" in os.environ:
        print(f"This workflow: {'yes' if component else 'NOT run'}")
    else:
        print(f"Protobuf comparison with Go: {'yes' if proto else 'NOT run'}")
        print(f"Evals: {'yes' if evals else 'NOT run'}")
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        print(f"packages={packages}", file=output)
        print(f"proto={str(proto).lower()}", file=output)
        print(f"evals={str(evals).lower()}", file=output)
        print(f"component={str(component).lower()}", file=output)


if __name__ == "__main__":
    main()
