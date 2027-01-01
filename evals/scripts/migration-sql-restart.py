"""Restart only the disposable SQL service supplied by this Actions job."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time


env = os.environ
container = env["MIGRATION_SQL_CONTAINER"]
mysql = env["MIGRATION_MYSQL"] == "true"
image = "mysql:8.4" if mysql else "postgres:17.5"
port = "33306" if mysql else "5432"
state_file = Path(env["RUNNER_TEMP"]) / "migration-sql-members.json"
if not (
    all(env.get(k) == "true" for k in ("GITHUB_ACTIONS", "MIGRATION_SQL_RESTART", "MIGRATION_LOSS"))
    and (env.get("MIGRATION_CRASH") == "true" or env.get("MIGRATION_LIVE_SQL") == "true")
    and env["SQL_HOST"] == "127.0.0.1"
    and env["SQL_PORT"] == port
    and env["DBNAME"] == "temporal_business_ids"
    and env["VISIBILITY_DBNAME"] == "temporal_visibility_business_ids"
    and re.fullmatch(r"[0-9a-f]{64}", container)
):
    raise RuntimeError("expected a disposable migration SQL service")


def inspect_service():
    info = json.loads(subprocess.check_output(["docker", "container", "inspect", container]))[0]
    binding = info["NetworkSettings"]["Ports"]["3306/tcp" if mysql else "5432/tcp"]
    if (info["Id"] != container or info["Config"]["Image"] != image
            or not any(b["HostPort"] == port for b in binding) or not info["State"]["Running"]):
        raise RuntimeError("unexpected SQL container identity, port or state")
    return info["State"]["StartedAt"]


def query_rows(query):
    if mysql:
        cmd = ["mysql", "--no-defaults", "-N", "-B", "-u", "root"]
        secret = "MYSQL_PWD"
    else:
        cmd = ["psql", "-XAt", "-F", "\t", "-v", "ON_ERROR_STOP=1", "-U", "temporal"]
        secret = "PGPASSWORD"
    cmd += ["-h", "127.0.0.1", "-P" if mysql else "-p", port, env["DBNAME"]]
    out = subprocess.check_output(cmd, text=True, input=query, timeout=4,
                                  env={**env, secret: env["SQL_PASSWORD"]}, stderr=subprocess.PIPE)
    return [line.split("\t") for line in out.splitlines()]


def members():
    # Pinned persistence.ServiceType values for Frontend, Matching and Worker.
    key = "HEX(host_id)" if mysql else "encode(host_id,'hex')"
    rows = query_rows(f"SELECT role, {key}, last_heartbeat FROM cluster_membership WHERE role IN (1,3,4);\n")
    if len(rows) != 3 or {row[0] for row in rows} != {"1", "3", "4"}:
        raise RuntimeError(f"unexpected companion membership: {rows}")
    return {role: [host, stamp] for role, host, stamp in rows}


action = sys.argv[1]
if action in ("stop", "start", "starts") and env.get("MIGRATION_SQL_STARTS") != "true":
    raise RuntimeError("expected the bounded workflow start fixture")
if action == "stop":
    state_file.write_text(json.dumps([inspect_service(), members()]))
    subprocess.run(["docker", "container", "stop", "--time", "12", container],
                   check=True, timeout=20, stdout=subprocess.DEVNULL)
    status = subprocess.check_output(["docker", "inspect", "--format", "{{.State.Status}}", container], text=True)
    if status.strip() != "exited":
        raise RuntimeError("SQL downtime was not confirmed")
    print(f"SQL service stopped {image}")
elif action in ("restart", "start"):
    if action == "start":
        old, before = json.loads(state_file.read_text())
        subprocess.run(["docker", "container", "start", container], check=True, timeout=15, stdout=subprocess.DEVNULL)
    else:
        old = inspect_service()
        before = members()
        subprocess.run(["docker", "container", "restart", "--time", "12", container],
                       check=True, timeout=20, stdout=subprocess.DEVNULL)
    new = inspect_service()
    if new == old:
        raise RuntimeError("SQL container start time did not change")
    deadline = time.monotonic() + 15
    while True:
        try:
            baseline = members()
            break
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.25)
    if any(before[r][0] != baseline[r][0] for r in before):
        raise RuntimeError("companion host changed during SQL restart")
    state_file.write_text(json.dumps([new, baseline]))
    print(f"Migration SQL restarted {image} {old} -> {new} membership readable")
elif action == "starts":
    expected = json.load(sys.stdin)
    count = 72 if env.get("MIGRATION_SQL_MIXED") == "true" else 3
    if len(expected) != count or not all(re.fullmatch(r"sql-start-[0-9a-f-]{36}", k) for k in expected):
        raise RuntimeError("unexpected workflow fixture IDs")
    ids = ",".join(f"'{k}'" for k in expected)
    key = "LOWER(HEX(run_id))" if mysql else "encode(run_id,'hex')"
    actual = query_rows(f"SELECT workflow_id, {key}, next_event_id FROM executions WHERE workflow_id IN ({ids});\n")
    if sorted(actual) != sorted([k, v.replace("-", ""), "4"] for k, v in expected.items()):
        raise RuntimeError(f"unexpected durable runs: {actual}")
    print(f"SQL start rows verified {image} requests={count} runs={count} next_event_id=4")
elif action == "verify":
    started, baseline = json.loads(state_file.read_text())
    if inspect_service() != started:
        raise RuntimeError("SQL restarted again during recovery")
    deadline = time.monotonic() + 20
    while True:
        current = members()
        if all(current[r][0] == host and current[r][1] > stamp for r, (host, stamp) in baseline.items()):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError(f"missing fresh companion writes: {baseline} -> {current}")
        time.sleep(1)
    print(f"Migration companions reconnected {image} frontend=1 matching=3 worker=4 fresh_writes=3")
else:
    raise ValueError("unknown SQL recovery step")
