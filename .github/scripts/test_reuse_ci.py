"""Exercise the production gate on real Actions metadata without starting a CI run."""

from copy import deepcopy
import os
from pathlib import Path
import re
import tempfile
from unittest.mock import patch

import reuse_ci


sha = os.environ["PROOF_SHA"]
assert re.fullmatch("[0-9a-f]{40}", sha)
repo = os.environ["GITHUB_REPOSITORY"]
repo_id = int(os.environ["GITHUB_REPOSITORY_ID"])
responses = {}


def record(path):
    responses[path] = reuse_ci.api(path)
    return responses[path]


run_id = reuse_ci.lookup(repo, repo_id, sha, record)
assert run_id, "expected a complete real full dispatch"
print(f"Accepted {repo} full dispatch {run_id} at {sha}")
workflow, listing, jobs, latest = responses


def gate(data, event="push", ref="refs/heads/main"):
    with tempfile.TemporaryDirectory() as directory:
        output = Path(directory, "output")
        output.touch()
        env = dict(GITHUB_SHA=sha, GITHUB_EVENT_NAME=event, GITHUB_REF=ref,
                   GITHUB_OUTPUT=str(output), GITHUB_STEP_SUMMARY=str(output.with_suffix(".md")))
        with patch.dict(os.environ, env), patch.object(reuse_ci, "api", side_effect=data.__getitem__):
            reuse_ci.main()
        return output.read_text()


assert gate(responses) == "reuse=true\n"
assert not gate(responses, event="workflow_dispatch")
assert not gate(responses, event="pull_request")
assert not gate(responses, ref="refs/heads/worker/main")
assert not gate({})


def reject(label, change):
    data = deepcopy(responses)
    change(data)
    assert not gate(data), label
    print("Rejected", label)


for key, value in [
    ("event", "push"), ("head_sha", "0" * 40), ("workflow_id", -1),
    ("path", ".github/workflows/evals-matrix.yml"), ("run_attempt", 2),
    ("conclusion", "failure"), ("status", "in_progress"), ("referenced_workflows", []),
    ("head_repository", {"id": -1, "full_name": repo}), ("repository", None),
]:
    reject(key, lambda data: data[listing]["workflow_runs"][0].update({key: value}))

reject("empty list", lambda data: data[listing].update(workflow_runs=[]))
reject("rerun during lookup", lambda data: data[latest].update(run_attempt=2))
reject("truncated page", lambda data: data[jobs].update(total_count=101))
reject("missing job", lambda data: data[jobs]["jobs"].pop())
reject("duplicate job", lambda data: data[jobs]["jobs"].__setitem__(0, data[jobs]["jobs"][1]))
for i, job in enumerate(responses[jobs]["jobs"]):
    if job["name"] == "affected":
        reject("partial selector", lambda data: data[jobs]["jobs"][i].update(conclusion="success"))
        continue
    reject(job["name"], lambda data: data[jobs]["jobs"][i].update(conclusion="skipped"))
    reject("wrong job SHA", lambda data: data[jobs]["jobs"][i].update(head_sha="0" * 40))
    for j, step in enumerate(job["steps"]):
        if step["name"] in reuse_ci.REQUIRED[job["name"]]:
            def change(data):
                data[jobs]["jobs"][i]["steps"][j]["conclusion"] = "skipped"
            reject(step["name"], change)
            reject("missing " + step["name"], lambda data: data[jobs]["jobs"][i]["steps"].pop(j))
print("All reuse controls passed")
