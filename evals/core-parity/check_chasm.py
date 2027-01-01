"""Require direct evidence in addition to the scenario's state assertions."""
import json
import sys
from pathlib import Path

root = Path(sys.argv[1])
families = {
    "ActivityService": "activity",
    "SchedulerService": "scheduler",
    "ConcurrencyService": "flowcontrol",
    "NexusOperationService": "nexusoperation",
}
ledger = Path(__file__).resolve().parents[2] / "doc/memory/core-parity/rpc.tsv"
methods = {}
for line in ledger.read_text().splitlines():
    service, name, *fields = line.split("\t")
    if service in families and (fields[-1] == "-" or fields[-1].startswith("chasm-method-evidence.md ")):
        methods[name] = f"/temporal.server.chasm.lib.{families[service]}.proto.v1.{service}/{name}"
assert len(methods) == 22
errors = {
    "DescribeActivityExecution": "NotFound", "Batch": "NotFound",
    "StartNexusOperation": "AlreadyExists", "RequestCancelNexusOperation": "FailedPrecondition",
    "DescribeNexusOperation": "InvalidArgument", "CreateSchedule": "AlreadyExists",
    "DescribeSchedule": "NotFound", "CreateSentinel": "AlreadyExists",
    "CreateFromMigrationState": "Unavailable", "MigrateToWorkflow": "FailedPrecondition",
}
failed = []
with (root / "methods.tsv").open("w") as out:
    for owner in ("go", "rust"):
        calls = [json.loads(line) for line in (root / f"{owner}.jsonl").read_text().splitlines()]
        pids = {}
        for call in calls:
            assert call["peer"] == "127.0.0.1:7234" and call["owner"] == owner
            assert pids.setdefault(call["phase"], call["pid"]) == call["pid"] > 0
        assert set(pids) == {"initial", "recovered"} and len(set(pids.values())) == 2
        for name, path in methods.items():
            codes = {c["code"] for c in calls if c["method"] == path}
            expected = {"Unimplemented" if owner == "rust" and name == "PatchSchedule" else "OK"}
            if name in errors:
                expected.add(errors[name])
            print(owner, path, ",".join(sorted(codes)), sep="\t", file=out)
            if owner == "go" and name == "DescribeSchedule":
                expected.add("FailedPrecondition")
            if owner == "rust" and name in {"StartActivityExecution", "PauseActivityExecution", "UpdateActivityExecutionOptions"}:
                expected.add("Unimplemented")
            if codes != expected:
                failed.append((owner, name, codes, expected))
assert not failed, failed
