#!/usr/bin/env python3
"""Decides whether what a branch adds to main can change the evals.

Usage: evals-needed.py <base>. Prints the reason and writes `needed=true|false` to $GITHUB_OUTPUT.

Compares with the merge base rather than with the previous push: otherwise a push that only touches
docs would replace the failed run of the push before it with a skipped, green one.
"""

import os
import subprocess
import sys
import tomllib

SERVER = "temporal-server"
# Everything that is not listed here and not an unused crate counts as relevant.
IRRELEVANT = ("doc/", ".github/workflows/ci.yml", ".github/workflows/lock.yml")


def git(*args):
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def read_toml(commit, path):
    return tomllib.loads(git("show", f"{commit}:{path}"))


def server_crates(commit):
    """Directories of the server's crate and of the workspace crates that it is built from."""
    paths = git("ls-tree", "-r", "--name-only", commit, "rust/crates").splitlines()
    manifests = {}
    for path in paths:
        if path.count("/") == 3 and path.endswith("/Cargo.toml"):
            manifest = read_toml(commit, path)
            manifests[manifest["package"]["name"]] = (path.removesuffix("Cargo.toml"), manifest)
    crates, queue = {}, [SERVER]
    while queue:
        name = queue.pop()
        if name in crates or name not in manifests:
            continue
        directory, manifest = manifests[name]
        crates[name] = directory
        for scope in [manifest, *manifest.get("target", {}).values()]:
            for kind in ("dependencies", "build-dependencies"):
                for alias, spec in scope.get(kind, {}).items():
                    renamed = spec.get("package") if isinstance(spec, dict) else None
                    queue.append(renamed or alias)
    return set(crates.values())


def locked_packages(commit):
    """The entries of Cargo.lock that the server is built from."""
    by_name = {}
    for package in read_toml(commit, "rust/Cargo.lock")["package"]:
        by_name.setdefault(package["name"], []).append(package)
    found, queue = {}, [SERVER]
    while queue:
        name, _, version = queue.pop().partition(" ")
        for package in by_name.get(name, []):
            key = (name, package["version"])
            if key in found or (version and version.split(" ")[0] != package["version"]):
                continue
            found[key] = package
            queue += package.get("dependencies", [])
    return found


def reason(base):
    files = git("diff", "--name-only", "--no-renames", f"{base}...HEAD").splitlines()
    merge_base = git("merge-base", base, "HEAD").strip()
    used = server_crates(merge_base) | server_crates("HEAD")
    for path in files:
        if path.startswith(IRRELEVANT) or path.endswith(".md"):
            continue
        if path == "rust/Cargo.lock":
            if locked_packages(merge_base) != locked_packages("HEAD"):
                return "Cargo.lock changes a dependency of the server"
        elif not path.startswith("rust/crates/") or path.startswith(tuple(used)):
            return f"{path} differs from main"
    return None


found = reason(sys.argv[1])
print(f"Evals needed: {found}" if found else "Evals skipped: nothing the server is built from differs from main")
with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
    print(f"needed={'true' if found else 'false'}", file=output)
