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


def sql_client():
    if mysql:
        cmd = ["mysql", "--no-defaults", "-N", "-B", "-u", "root"]
        secret = "MYSQL_PWD"
    else:
        cmd = ["psql", "-XAtq", "-F", "\t", "-v", "ON_ERROR_STOP=1", "-U", "temporal"]
        secret = "PGPASSWORD"
    cmd += ["-h", "127.0.0.1", "-P" if mysql else "-p", port, env["DBNAME"]]
    return cmd, {**env, secret: env["SQL_PASSWORD"]}


def query_rows(query):
    cmd, client_env = sql_client()
    out = subprocess.check_output(cmd, text=True, input=query, timeout=4, env=client_env, stderr=subprocess.PIPE)
    return [line.split("\t") for line in out.splitlines()]


def members():
    # Pinned persistence.ServiceType values for Frontend, Matching and Worker.
    key = "HEX(host_id)" if mysql else "encode(host_id,'hex')"
    rows = query_rows(f"SELECT role, {key}, last_heartbeat FROM cluster_membership WHERE role IN (1,3,4);\n")
    if len(rows) != 3 or {row[0] for row in rows} != {"1", "3", "4"}:
        raise RuntimeError(f"unexpected companion membership: {rows}")
    return {role: [host, stamp] for role, host, stamp in rows}


action = sys.argv[1]
if action in ("lock", "audit-locks"):
    if env.get("MIGRATION_SQL_LOCK") != "true" or env.get("MIGRATION_SQL_POOL") != "true":
        raise RuntimeError("expected dedicated row lock fixture")
    inspect_service()
    impl = sys.argv[2]
    offset = ("go", "rust").index(impl) * 3
    if action == "audit-locks":
        rows = query_rows(f"BEGIN;\nSELECT id,touches FROM eval_branch_lock WHERE id BETWEEN {offset+1} AND {offset+3} "
                          "ORDER BY id FOR UPDATE NOWAIT;\nROLLBACK;\n")
        if [r[0] for r in rows] != [str(offset+i) for i in (1, 2, 3)]:
            raise RuntimeError(f"missing fixture rows: {rows}")
        if env.get("MIGRATION_SQL_NATIVE") == "true" and any(r[1] != "0" for r in rows):
            raise RuntimeError("blocked update persisted")
        print(f"SQL locks reacquired impl={impl} rows={rows}")
        if impl == "rust":
            query_rows("DROP TABLE eval_branch_lock;\n")
        sys.exit(0)
    phase = sys.argv[3]
    row = offset + ("resume", "expire", "cancel").index(phase) + 1
    if row == 1:
        query_rows("CREATE TABLE eval_branch_lock (id INT PRIMARY KEY, touches INT NOT NULL);\n"
                   "INSERT INTO eval_branch_lock VALUES (1,0),(2,0),(3,0),(4,0),(5,0),(6,0);\n")
    directory = Path(env["RESULTS"]) / "namespace-logs" / f"pool-{impl}"
    marker = directory / "lock-row"
    native = env.get("MIGRATION_SQL_NATIVE") == "true"
    if native:
        query_rows(f"INSERT INTO eval_branch_lock VALUES ({row+10},0);\n")
    cmd, client_env = sql_client()
    cmd.insert(2 if mysql else 1, "--unbuffered" if mysql else "-q")
    session = "CONNECTION_ID()" if mysql else "pg_backend_pid()"
    with subprocess.Popen(cmd, env=client_env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as holder:
        try:
            holder.stdin.write(f"BEGIN;\nSELECT {session} FROM eval_branch_lock WHERE id={row} FOR UPDATE;\n")
            holder.stdin.flush()
            pid = int(holder.stdout.readline())
            if mysql:
                blockers = ("SELECT COUNT(*) FROM performance_schema.data_lock_waits w "
                            "JOIN performance_schema.threads t ON t.THREAD_ID=w.BLOCKING_THREAD_ID "
                            "JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID "
                            f"WHERE t.PROCESSLIST_ID={pid} AND l.OBJECT_NAME='eval_branch_lock' AND l.LOCK_TYPE='RECORD';\n")
            else:
                blockers = (f"SELECT COUNT(*) FROM pg_stat_activity WHERE {pid}=ANY(pg_blocking_pids(pid)) "
                            "AND wait_event_type='Lock' AND query LIKE 'UPDATE eval_branch_lock%';\n")
            marker.write_text(str(row))
            (directory / f"{phase}.held").touch()
            deadline = time.monotonic() + 7
            while query_rows(blockers) != [["1"]]:
                if time.monotonic() >= deadline:
                    raise RuntimeError("no matching SQL lock waiter")
                time.sleep(0.01)
            print(f"SQL lock observed impl={impl} phase={phase} row={row}", flush=True)
            (directory / f"{phase}.waiting").touch()
            if native:
                code = "1205" if mysql else "55P03"
                while not (directory / f"native-{code}-{row}").exists():
                    if time.monotonic() >= deadline:
                        raise RuntimeError("missing native timeout and rollback")
                    time.sleep(0.005)
                if query_rows(f"BEGIN;\nSELECT touches FROM eval_branch_lock WHERE id={row+10} FOR UPDATE NOWAIT;\nROLLBACK;\n") != [["0"]]:
                    raise RuntimeError("sentinel update survived rollback")
                print(f"SQL native rollback impl={impl} phase={phase} row={row} code={code}", flush=True)
            while not (directory / f"{phase}.release").exists():
                if time.monotonic() >= deadline:
                    raise RuntimeError("lock release not requested")
                time.sleep(0.005)
        finally:
            marker.unlink(missing_ok=True)
            holder.stdin.write("ROLLBACK;\n")
            holder.stdin.close()
            if holder.wait(timeout=3):
                raise RuntimeError("fixture rollback failed")
    sys.exit(0)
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
