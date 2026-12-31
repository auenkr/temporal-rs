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
                   env=dict(env, FETCH=fetch), timeout=30, check=True)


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


for mode in ("mid", "boundary"):
    for first, second in (("go", "rust"), ("rust", "go")):
        env = dict(os.environ, MODE=mode, STARTER=first)
        source(env, "setup")
        ready = results / f"{mode}-{first}.listening"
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
                worker(env, "first", first)
                source(env, "before")
                worker(env, "restart", second)
                source(env, "after")
                worker(env, "final", first)
                if admin.wait(timeout=15) != 0:
                    raise RuntimeError(f"Admin failed, exit {admin.returncode}")
                source(env, "final")
            finally:
                if admin.poll() is None:
                    admin.kill()
