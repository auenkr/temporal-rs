"""Exercise the stdin interface in an isolated interpreter with fixture data."""
import json
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
CHECK = HERE.parents[1] / "namespace-dlq-readiness.py"
base = json.loads((HERE / "consistent.json").read_text())


def check(data, expected, reason=None):
    payload = data if isinstance(data, str) else json.dumps(data)
    result = subprocess.run([sys.executable, "-I", "-B", str(CHECK)], input=payload,
                            text=True, capture_output=True, timeout=5)
    report = json.loads(result.stdout)
    assert result.returncode == {"consistent": 0, "blocked": 1, "indeterminate": 2}[expected], report
    assert report["status"] == expected and report["replay_authorized"] is False
    if reason:
        assert reason in report["blockers"] + report["indeterminate"], report
    return report


check(base, "consistent")
check(dict(base, max_stored=-1, ack=-1), "consistent")
refill = check((HERE / "refill.json").read_text(), "blocked", "hidden rows require reconciliation")
assert "writers.rollback" in refill["indeterminate"] and "max_issued" in refill["indeterminate"]
for key in base:
    check({k: v for k, v in base.items() if k != key}, "indeterminate")
    check(dict(base, **{key: None}), "indeterminate")
    if base[key] is True:
        check(dict(base, **{key: False}), "blocked", key)
for role in ("go", "rust", "rollback", "extra"):
    for mode, outcome in (("bypass", "blocked"), ("unknown", "indeterminate")):
        check(dict(base, writers={**base["writers"], role: mode}), outcome, "writers." + role)
for value in (0, -1, 2**63 - 1):
    check(dict(base, purge_bounds=[value]), "blocked", "purge_bounds[0] unbounded")
check(dict(base, purge_bounds=[1]), "blocked", "purge_bounds[0] outstanding")
check(dict(base, cursors=[0]), "blocked", "cursors[0] outstanding")
check(dict(base, ack=2**63 - 1), "blocked", "ID space exhausted")
check(dict(base, ack=4), "blocked", "stored maximum below or at ack contradicts zero hidden rows")
check(dict(base, writers={"go": "enforced", "rust": "enforced"}), "indeterminate", "writers.rollback")
check(dict(base, next_id=7), "blocked", "next_id does not clear known floor")
check(dict(base, max_issued=3), "blocked", "issued history below stored maximum")
for bad in (True, 1.5, "1", 2**63, -2):
    check(dict(base, ack=bad), "indeterminate", "ack")
for bad in ('{"ack":1,"ack":2}', '{', '[]', dict(base, cursors=[None]), dict(base, extra=True)):
    check(bad, "indeterminate")
print("Offline namespace DLQ metadata checks passed")


def check_frozen_windows():
    # Exact summary lines from job 164175054693. Owners identify readers.
    remaining = {
        f"dlq-{operation}-{first}-{second}-{index}": owner
        for operation in ("merge", "purge")
        for first, second in (("go", "go"), ("go", "rust"), ("rust", "go"))
        for index, owner in enumerate((first, second, first))
    }
    totals = {"blocked": 0, "indeterminate": 0}
    for line in (HERE / "53021322015.txt").read_text().splitlines():
        prefix, name, *fields = line.split()
        row = dict(field.split("=", 1) for field in fields)
        assert prefix == "Admin" and len(fields) == len(row) == 6
        assert remaining.pop(name) == row["owner"] and row["unchanged"] == "true"
        ids = [int(value) for value in row["stored"].split(",")]
        ack = int(row["ack"])
        hidden = [value for value in ids if value <= ack]
        assert ids == [0, 1, 2] and int(row["visible"]) == len(ids) - len(hidden)
        version, bound, count, size, low, high = row["diagnostic"].split("|")
        assert int(version) >= 0 and int(bound) == ack and int(count) == len(ids)
        assert int(size) == len(hidden)
        assert (low, high) == ((str(min(hidden)), str(max(hidden))) if hidden else ("", ""))

        evidence = dict(ack=ack, max_stored=max(ids), hidden_count=len(hidden))
        expected = "indeterminate" if name.startswith("dlq-merge-rust-go-") else "blocked"
        report = check(evidence, expected)
        assert set(report["indeterminate"]) == set(base) - set(evidence), report
        assert report["blockers"] == (["hidden rows require reconciliation"] if hidden else [])
        totals[report["status"]] += 1
        print(name, json.dumps(report, sort_keys=True))
    assert not remaining and totals == {"blocked": 15, "indeterminate": 3}, totals
    print("Frozen DLQ windows", totals)


check_frozen_windows()

# Even a retained counter and a next ID above both old bounds cannot
# authenticate old references. With no enforcement proof, fail closed.
cutover = dict(base, max_issued=4, max_stored=-1, next_id=5, ack=1)
cutover["writers"] = {"go": "enforced", "rust": "fenced", "rollback": "enforced"}
stale = check(dict(cutover, cursors=[0], purge_bounds=[1]), "blocked")
assert stale["blockers"] == ["cursors[0] outstanding", "purge_bounds[0] outstanding"]
for mode, outcome in (("bypass", "blocked"), (None, "indeterminate")):
    check(dict(cutover, writers={**cutover["writers"], "rollback": mode}),
          outcome, "writers.rollback")

# Same old references after the 24-commit SQLite race and rollback write.
recovered = dict(cutover, max_issued=29, max_stored=29, next_id=30)
check(dict(recovered, cursors=[0]), "blocked", "cursors[0] outstanding")
check(dict(recovered, purge_bounds=[1]), "blocked", "purge_bounds[0] outstanding")

alternated = dict(recovered, max_issued=42, max_stored=42, next_id=43)
check(dict(alternated, cursors=[0]), "blocked", "cursors[0] outstanding")
check(dict(alternated, purge_bounds=[1]), "blocked", "purge_bounds[0] outstanding")

after_free = dict(alternated, max_issued=235, max_stored=235, next_id=236)
check(dict(after_free, cursors=[0]), "blocked", "cursors[0] outstanding")
check(dict(after_free, purge_bounds=[1]), "blocked", "purge_bounds[0] outstanding")

# Correct PostgreSQL insert results cannot validate retained references.
pg = dict(alternated, max_issued=200, max_stored=200, next_id=201)
check(dict(pg, cursors=[198]), "blocked", "cursors[0] outstanding")
check(dict(pg, purge_bounds=[1]), "blocked", "purge_bounds[0] outstanding")

# Prior reports can establish a durable floor but say nothing about invalidation.
new_fields = {"participants", "participants_complete", "committed_ids_verified",
              "invalidation_atomic", "generation_restore_verified", "legacy_references_fenced"}
old = check({k: v for k, v in base.items() if k not in new_fields}, "indeterminate")
assert set(old["indeterminate"]) == new_fields
roles = base["participants"]
for role in roles:
    partial = {k: v for k, v in roles.items() if k != role}
    check(dict(base, participants=partial), "indeterminate", "participants." + role)
for role in (*roles, "repair"):
    for mode, status in (("bypass", "blocked"), ("legacy", "blocked"),
                         (None, "indeterminate"), ("enforced", "indeterminate")):
        check(dict(base, participants={**roles, role: mode}), status, "participants." + role)

# The allocator may survive a downgrade while the old Admin path ignores epochs.
downgrade = dict(base, writers={**base["writers"], "rollback": "enforced"})
check(dict(downgrade, participants={**roles, "rollback": "legacy"}),
      "blocked", "participants.rollback")
check(dict(downgrade, participants={**roles, "rollback": "coordinated"}), "consistent")
check(dict(base, writers={**base["writers"], "rollback": "legacy"}),
      "blocked", "writers.rollback")
mixed = check(dict(downgrade, participants={**roles, "drain": "legacy", "rollback": None},
                   invalidation_atomic=False, generation_restore_verified=None),
              "blocked", "participants.drain")
assert set(mixed["blockers"]) == {"invalidation_atomic", "participants.drain"}
assert set(mixed["indeterminate"]) == {"generation_restore_verified", "participants.rollback"}
for key in new_fields - {"participants"}:
    check(dict(base, **{key: "unknown"}), "indeterminate", key)
print("Participation, invalidation and legacy rollback checks passed")
