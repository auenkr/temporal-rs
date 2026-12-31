"""Actions-only process boundaries for the isolated Worker processors."""

import os
from pathlib import Path
import signal
import subprocess
import time


if os.environ.get("GITHUB_ACTIONS") != "true":
    raise SystemExit("requires disposable Actions PostgreSQL")

results = Path(os.environ["RESULTS"])
commands = {
    "go": [os.environ["GO_TEST"], "-test.v", "-test.run=^TestSeedBatchReplay$"],
    "rust": [os.environ["RUST_TEST"], "--ignored", "--exact",
             "replicator::tests::seed_batch_replay", "--nocapture"],
}


def source(env, fetch):
    subprocess.run([env["ADMIN_TEST"], "-test.v", "-test.run=^TestSeedAdminPostgres$"],
                   env=dict(env, FETCH=fetch), timeout=55, check=True)


def worker(env, phase, kind):
    label = f"{env['MODE']}-{env['STARTER']}-{phase}"
    ready = results / f"{label}.ready"
    if ready.exists():
        raise RuntimeError(f"stale marker {ready}")
    with subprocess.Popen(commands[kind], env=dict(env, PHASE=phase, READY=str(ready))) as proc:
        print(label, kind, proc.pid, flush=True)
        try:
            deadline = time.monotonic() + 45
            while not ready.exists():
                if proc.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError(f"{label} failed to reach checkpoint, exit {proc.poll()}")
                time.sleep(0.05)
            if phase != "final":
                proc.kill()
            expected = 0 if phase == "final" else -signal.SIGKILL
            if proc.wait(timeout=10) != expected:
                raise RuntimeError(f"{label} unexpected exit {proc.returncode}")
        finally:
            if proc.poll() is None:
                proc.kill()


def exercise(env, first, second):
    worker(env, "first", first)
    source(env, "before")
    if env["MODE"] in ("open", "update", "lost", "recovery", "durable", "same", "mixed", "stale", "fresh", "stalesame", "freshsame"):
        replaced = results / f"{env['MODE']}-{first}.replaced"
        deadline = time.monotonic() + 100
        while not replaced.exists():
            if time.monotonic() > deadline:
                raise RuntimeError("Matching replacement did not recover")
            time.sleep(0.05)
    worker(env, "restart", second)
    source(env, "after")
    worker(env, "final", first)


def rust_frontend(env, first, second):
    suffix = f"seed_{env['MODE']}_{first}_rust_{env['GLOBAL_KIND']}"
    server_env = dict(
        PATH=env["PATH"], HOME=env["HOME"], DB="postgres12", POSTGRES_SEEDS="127.0.0.1",
        DB_PORT="5432", POSTGRES_USER="temporal", POSTGRES_PWD="temporal",
        DBNAME=f"temporal_{suffix}", VISIBILITY_DBNAME=f"temporal_visibility_{suffix}",
        NUM_HISTORY_SHARDS="4", BIND_ON_IP="127.0.0.1", TEMPORAL_BROADCAST_ADDRESS="127.0.0.1",
        DYNAMIC_CONFIG_FILE_PATH=str(Path(__file__).resolve().parents[2] / "config/dynamicconfig.yaml"),
        LOG_LEVEL="info", FRONTEND_GRPC_PORT="17233", FRONTEND_HTTP_PORT="17243",
        FRONTEND_MEMBERSHIP_PORT="16933",
    )
    with (results / f"{suffix}.log").open("w") as log, subprocess.Popen(
        [env["RUST_SERVER"], "--allow-no-auth", "start", "--service", "frontend"],
        env=server_env, stdout=log, stderr=subprocess.STDOUT,
    ) as admin:
        try:
            source(env, "health")
            print("Rust Frontend", admin.pid, suffix, flush=True)
            exercise(env, first, second)
            if admin.poll() is not None:
                raise RuntimeError(f"Rust Frontend exited early {admin.returncode}")
        finally:
            admin.terminate()
            try:
                admin.wait(timeout=30)
            except subprocess.TimeoutExpired:
                admin.kill()
                raise


def go_admin(env, first, second):
    ready = results / f"{env['MODE']}-{first}.listening"
    if ready.exists():
        raise RuntimeError(f"stale marker {ready}")
    with subprocess.Popen(
        [env["ADMIN_TEST"], "-test.v", "-test.run=^TestSeedAdminPostgres$"],
        env=dict(env, FETCH="serve", ADMIN_READY=str(ready)),
    ) as admin:
        try:
            deadline = time.monotonic() + 30
            while not ready.exists():
                if admin.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError(f"Admin startup failed, exit {admin.poll()}")
                time.sleep(0.05)
            exercise(env, first, second)
            if admin.wait(timeout=15) != 0:
                raise RuntimeError(f"Admin failed, exit {admin.returncode}")
        finally:
            if admin.poll() is None:
                admin.kill()


serve = {"go": go_admin, "rust": rust_frontend}[os.environ["SOURCE_ADMIN"]]
first = os.environ["STARTER"]
second = {"go": "rust", "rust": "go"}[first]
if os.environ["MODE"].endswith("same"):
    second = first
source(os.environ, "setup")
serve(os.environ, first, second)
source(os.environ, "final")
