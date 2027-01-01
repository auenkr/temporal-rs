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


def members():
    # Pinned persistence.ServiceType values for Frontend, Matching and Worker.
    if mysql:
        cmd = ["mysql", "--no-defaults", "-N", "-B", "-u", "root"]
        secret, key = "MYSQL_PWD", "HEX(host_id)"
    else:
        cmd = ["psql", "-XAt", "-F", "\t", "-v", "ON_ERROR_STOP=1", "-U", "temporal"]
        secret, key = "PGPASSWORD", "encode(host_id,'hex')"
    cmd += ["-h", "127.0.0.1", "-P" if mysql else "-p", port, env["DBNAME"]]
    query = f"SELECT role, {key}, last_heartbeat FROM cluster_membership WHERE role IN (1,3,4);\n"
    out = subprocess.check_output(cmd, text=True, input=query, timeout=4,
                                  env={**env, secret: env["SQL_PASSWORD"]}, stderr=subprocess.PIPE)
    rows = [line.split("\t") for line in out.splitlines()]
    if len(rows) != 3 or {row[0] for row in rows} != {"1", "3", "4"}:
        raise RuntimeError(f"unexpected companion membership: {rows}")
    return {role: [host, stamp] for role, host, stamp in rows}


if sys.argv[1] == "restart":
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
elif sys.argv[1] == "verify":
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
