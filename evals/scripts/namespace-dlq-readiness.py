"""Offline namespace DLQ cutover evidence check. Reads one JSON object on stdin."""
import json
import sys

MAX_ID = (1 << 63) - 1


def unique(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate field")
        obj[key] = value
    return obj


def assess(data):
    blocked, unknown = [], []
    flags = ("quiescent", "writers_complete", "references_complete",
             "commit_ordered", "counter_durable", "restore_floor_verified",
             "guarded_deletes", "unbounded_purge_disabled", "committed_ids_verified",
             "participants_complete", "invalidation_atomic", "generation_restore_verified",
             "legacy_references_fenced")
    numbers = ("ack", "max_stored", "max_issued", "next_id", "hidden_count")
    allowed = {*flags, *numbers, "writers", "participants", "cursors", "purge_bounds"}
    if not isinstance(data, dict):
        raise ValueError("expected object")
    if data.keys() - allowed:
        unknown.append("unexpected fields")
    for key in flags:
        if data.get(key) is False:
            blocked.append(key)
        elif data.get(key) is not True:
            unknown.append(key)

    # Allocation enforcement does not establish generation participation.
    for key, required, active in (
        ("writers", {"go", "rust", "rollback"}, "enforced"),
        ("participants", {"issue", "read", "merge", "purge", "drain", "restore", "rollback"},
         "coordinated"),
    ):
        roles = data.get(key)
        if not isinstance(roles, dict) or not roles:
            unknown.append(key)
            continue
        for role in sorted(set(roles) | required):
            mode = roles.get(role)
            if mode in ("bypass", "legacy"):
                blocked.append(f"{key}.{role}")
            elif mode not in (active, "fenced"):
                unknown.append(f"{key}.{role}")

    valid = {}
    for key in numbers:
        value = data.get(key)
        minimum = 0 if key in ("hidden_count", "next_id") else -1
        if type(value) is not int or not minimum <= value <= MAX_ID:
            unknown.append(key)
        else:
            valid[key] = value
    if valid.get("hidden_count", 0):
        blocked.append("hidden rows require reconciliation")
    if valid.get("max_stored", -1) > valid.get("max_issued", MAX_ID):
        blocked.append("issued history below stored maximum")

    if (valid.get("max_stored", -1) >= 0 and valid.get("ack", -1) >= valid["max_stored"]
            and valid.get("hidden_count") == 0):
        blocked.append("stored maximum below or at ack contradicts zero hidden rows")

    floor = max(0, *(valid.get(k, -1) for k in ("ack", "max_stored", "max_issued")))
    for key in ("cursors", "purge_bounds"):
        refs = data.get(key)
        if not isinstance(refs, list):
            unknown.append(key)
            continue
        for index, value in enumerate(refs):
            label = f"{key}[{index}]"
            if type(value) is not int or not -MAX_ID - 1 <= value <= MAX_ID:
                unknown.append(label)
                continue
            floor = max(floor, value)
            if key == "purge_bounds" and (value <= 0 or value == MAX_ID):
                blocked.append(label + " unbounded")
            else:
                # Even a low ID can skip or delete an earlier unapplied prefix.
                blocked.append(label + " outstanding")
    if floor == MAX_ID:
        blocked.append("ID space exhausted")
    if "next_id" in valid and valid["next_id"] <= floor:
        blocked.append("next_id does not clear known floor")
    return blocked, unknown


def main():
    try:
        blocked, unknown = assess(json.load(sys.stdin, object_pairs_hook=unique))
    except (ValueError, RecursionError):
        blocked, unknown = [], ["invalid or ambiguous JSON"]
    status = "blocked" if blocked else "indeterminate" if unknown else "consistent"
    print(json.dumps(dict(status=status, blockers=blocked, indeterminate=unknown,
                          replay_authorized=False), sort_keys=True))
    return {"consistent": 0, "blocked": 1, "indeterminate": 2}[status]


if __name__ == "__main__":
    sys.exit(main())
