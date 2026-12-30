"""Find a complete full CI dispatch for this exact main push. No evidence means run CI."""

from collections import Counter
import json
import os
import subprocess


LANES = (
    "baseline", "rust_frontend", "rust_history", "rust_matching",
    "rust_frontend_history", "rust_frontend_matching", "rust_history_matching", "rust_together",
)
BASELINE_ONLY = (
    "Inventory public frontend dispatch",
    "Compare rendered configurations",
    "Unported Rust services must fail the run",
)
REQUIRED = {
    "check": (
        "Check that the API protos match go.mod",
        "Check that nothing depends on the crate farmhash",
        "Install the Rust toolchain", "Formatting", "Clippy", "Build", "Test",
        "Check and test the Go harness",
        # This step is gated by inputs.full, even on main.
        "Compare namespace cleanup with the pinned Go replicator",
        "Compare protobuf encodings with Go",
    ),
    "evals / Build Go": ("Run ./.github/actions/go-server-tools", "Run ./.github/actions/go-harness"),
    "evals / Build Rust": (
        "Install the Rust toolchain", "Run ./.github/actions/rust-release",
        "Run ./.github/actions/rust-release",
        "Run ! cmp -s bin/temporal-server bin/temporal-server-worker-batch",
    ),
    "evals / All combinations passed": (
        "Identify the producing attempt of each lane", "Check the result of every combination",
    ),
}
for lane in LANES:
    REQUIRED["evals / " + lane] = (
        "Prepare the binaries and the schema",
        "Baseline (all services in Go)",
        "Compare the Rust services with the Go baseline",
        "Compare the isolated Rust Worker with the Go Worker",
        "Publish evals attempt 1",
    ) + (BASELINE_ONLY if lane == "baseline" else ())


def complete(page, run_id, sha):
    jobs = page["jobs"]
    expected = set(REQUIRED) | {"affected"}
    if page["total_count"] != len(expected) or len(jobs) != len(expected):
        return False
    if {job["name"] for job in jobs} != expected:
        return False
    for job in jobs:
        name = job["name"]
        if (job["run_id"], job["run_attempt"], job["head_sha"], job["status"]) != (
            run_id, 1, sha, "completed"
        ):
            return False
        # Full dispatches intentionally omit the affected-package selector.
        if name == "affected":
            if job["conclusion"] != "skipped":
                return False
            continue
        if job["conclusion"] != "success":
            return False
        passed = Counter()
        for step in job["steps"]:
            if step["status"] != "completed":
                return False
            if step["conclusion"] == "success":
                passed[step["name"]] += 1
            elif not (step["conclusion"] == "skipped" and step["name"] in BASELINE_ONLY
                      and name.startswith("evals / rust_")):
                return False
        if any(passed[key] != count for key, count in Counter(REQUIRED[name]).items()):
            return False
    return True


def api(path):
    result = subprocess.run(["gh", "api", path], check=True, capture_output=True, timeout=15)
    return json.loads(result.stdout)


def lookup(repo, repo_id, sha, get):
    base = f"repos/{repo}/actions"
    workflow = get(f"{base}/workflows/ci.yml")
    if workflow["path"] != ".github/workflows/ci.yml" or workflow["state"] != "active":
        return None
    # Only consider the latest dispatch, including pending and failed ones.
    page = get(f"{base}/workflows/ci.yml/runs?event=workflow_dispatch&head_sha={sha}&per_page=1")
    if not page["total_count"] or len(page["workflow_runs"]) != 1:
        return None
    run = page["workflow_runs"][0]
    run_id = run["id"]
    if not isinstance(run_id, int) or run_id <= 0:
        return None
    if (run["workflow_id"] != workflow["id"] or run["path"] != workflow["path"]
            or run["event"] != "workflow_dispatch" or run["head_sha"] != sha
            or run["status"] != "completed" or run["conclusion"] != "success"
            or run["run_attempt"] != 1):
        return None
    for key in ("repository", "head_repository"):
        if run[key]["id"] != repo_id or run[key]["full_name"] != repo:
            return None
    refs = run["referenced_workflows"]
    if len(refs) != 1 or refs[0]["sha"] != sha or refs[0]["path"] != (
        f"{repo}/.github/workflows/evals-matrix.yml@{sha}"
    ):
        return None
    jobs = get(f"{base}/runs/{run_id}/attempts/1/jobs?per_page=100")
    if not complete(jobs, run_id, sha):
        return None
    # A rerun could have started while fetching the jobs.
    latest = get(f"{base}/runs/{run_id}")
    if any(latest[k] != run[k] for k in (
        "id", "run_attempt", "status", "conclusion", "workflow_id", "head_sha", "event"
    )):
        return None
    return run_id


def main():
    env = os.environ
    if env["GITHUB_EVENT_NAME"] != "push" or env["GITHUB_REF"] != "refs/heads/main":
        return
    repo = env["GITHUB_REPOSITORY"]
    try:
        run_id = lookup(repo, int(env["GITHUB_REPOSITORY_ID"]), env["GITHUB_SHA"], api)
    except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError) as error:
        print(f"CI evidence unavailable ({type(error).__name__}). Running full checks.")
        return
    if not run_id:
        print("No complete full dispatch found. Running full checks.")
        return
    url = f"{env['GITHUB_SERVER_URL']}/{repo}/actions/runs/{run_id}"
    with open(env["GITHUB_STEP_SUMMARY"], "a") as summary:
        print(f"Reusing [full CI dispatch {run_id}]({url}) for `{env['GITHUB_SHA']}`.", file=summary)
        print("Main will still build and publish its own caches.", file=summary)
    with open(env["GITHUB_OUTPUT"], "a") as output:
        print("reuse=true", file=output)


if __name__ == "__main__":
    main()
