"""Differential checks on disposable Git histories, run only by GitHub Actions."""
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import affected
from worker_components import WORKFLOWS, components, select


def git(*args):
    subprocess.run(["git", *args], check=True, stdout=subprocess.DEVNULL)


def write(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(data)


def compare(old, declarations, path, data="changed", *, full=False):
    git("checkout", "-q", "-f", "base")
    write(path, data)
    git("add", ".")
    git("commit", "-qm", "change")
    result = select("base", "HEAD", declarations)
    for key, workflow in WORKFLOWS.items():
        output = Path("../old-output")
        output.write_text("")
        env = dict(os.environ, GITHUB_OUTPUT=str(output), COMPONENT_CRATES=" ".join(declarations[key]),
                   COMPONENT_WORKFLOW=f"owner/repo/{workflow}@refs/heads/worker/example")
        subprocess.run([sys.executable, old, "base"], check=True, env=env, stdout=subprocess.DEVNULL)
        previous = "component=true" in output.read_text().splitlines()
        if result[key] != (previous or full):
            raise AssertionError((path, key, previous, result))
    print(path, result)


def main():
    declarations = components()
    crates = affected.read_crates("HEAD")
    for name in ("server", "worker", "dynamicconfig", "membership", "namespace", "persistence",
                 "common", "worker-versioning", "history", "proto"):
        affected_crates = affected.with_dependents({"temporal-" + name}, crates)
        if affected_crates.isdisjoint(declarations["worker"]):
            raise AssertionError(f"worker compatibility misses temporal-{name}")
    # The legacy CLI remains in use by main and manual runs.
    old = Path(__file__).resolve().with_name("affected.py")
    with tempfile.TemporaryDirectory() as temp:
        repo = Path(temp, "fixture")
        repo.mkdir()
        os.chdir(repo)
        git("init", "-q")
        git("config", "user.email", "fixture@example.invalid")
        git("config", "user.name", "fixture")
        for name in {item for items in declarations.values() for item in items} | {"shared", "frontend"}:
            data = f'[package]\nname = "{name}"\nversion = "0.1.0"\n'
            if name == "temporal-server":
                data += '[dependencies]\ntemporal-membership = "1"\n'
            if name == "temporal-validation":
                data += '[build-dependencies]\nalias = { package = "shared", path = "../shared" }\n'
            if name == "temporal-membership":
                data += '[target."cfg(unix)".dev-dependencies]\nshared = "1"\n'
            write(f"rust/crates/{name}/Cargo.toml", data)
        write("rust/Cargo.toml", '[workspace.dependencies]\nshared="1"\n')
        lock = '[[package]]\nname="temporal-persistence"\nversion="1"\n'
        write("rust/Cargo.lock", lock)
        git("add", ".")
        git("commit", "-qm", "base")
        git("tag", "base")
        git("checkout", "--detach", "-q", "base")
        for path in ["doc/notes.md", "evals/internal/scenarios/scenarios.go",
                     "evals/scripts/compare-persistence.sh", ".github/workflows/affected.yml",
                     *WORKFLOWS.values(), "rust/crates/frontend/src/lib.rs",
                     "rust/crates/shared/src/lib.rs", "rust/crates/temporal-common/src/lib.rs",
                     "rust/crates/temporal-matching/src/lib.rs", "go", "rust/vendor/h2/src/lib.rs"]:
            compare(old, declarations, path)
        for path in ["rust/crates/temporal-server/src/cli.rs", "rust/crates/temporal-worker/src/lib.rs",
                     "rust/crates/temporal-membership/src/lib.rs", "rust/crates/shared/src/lib.rs",
                     "evals/worker/testdata/worker_cli_test.go", "evals/config/dynamicconfig.yaml"]:
            compare(old, declarations, path)
            if not select("base", "HEAD", declarations)["worker"]:
                raise AssertionError(f"worker compatibility skipped for {path}")
        compare(old, declarations, "rust/Cargo.toml", '[workspace.dependencies]\nshared="2"\n')
        compare(old, declarations, "rust/Cargo.lock", lock.replace('"1"', '"2"'))
        compare(old, declarations, ".github/workflows/worker-components.yml", full=True)
        compare(old, declarations, "rust/crates/unknown/file", full=True)


if __name__ == "__main__":
    main()
