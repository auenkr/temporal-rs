"""Resume an unversioned history read after the highest version reappears."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time


def compare(tmp):
    root = tmp / "history"
    root.mkdir()
    env = dict(os.environ, ROOT=str(root), SEED=str(root), KIND="history", MARK=str(tmp / "mark"),
               INPUT=str(tmp / "in"), OUTPUT=str(tmp / "out"), RESULT=str(tmp / "result"))
    commands = {"go": ["/tmp/go-probe", "-test.run=^TestVersionProbe$"],
                "rust": [sys.argv[1], "--exact", "version"]}
    subprocess.run(commands["go"], env=dict(env, PHASE="seed"), check=True)
    target, = root.glob("*_10.history")
    older, = root.glob("*_9.history")
    original = target.read_bytes()
    previous = older.read_bytes()

    def page(reader, expected, token=b"", pin=False):
        Path(env["INPUT"]).write_bytes(token)
        for key in ("RESULT", "OUTPUT"):
            Path(env[key]).unlink(missing_ok=True)
        subprocess.run(commands[reader], check=True, timeout=15,
                       env=dict(env, PIN="yes" if pin else "no",
                                MISS="yes" if expected == "missing" else "no"))
        actual = Path(env["RESULT"]).read_text()
        assert actual == expected, (reader, actual, expected)
        if actual == "missing":
            print(reader, "pinned v10 NotFound", flush=True)
            return
        out = Path(env["OUTPUT"]).read_bytes()
        version, index = map(int, actual.split("/"))
        if index < 3:
            assert json.loads(out) == {"CloseFailoverVersion": version, "NextBatchIdx": index}
        else:
            assert not out
        print(reader, "pin", pin, "in", token.hex(), "event", actual, "out", out.hex(), flush=True)
        return out

    def finish(reader, version, token, pin=False):
        token = page(reader, f"{version}/2", token, pin)
        page(reader, f"{version}/3", token, pin)

    baseline = {r: page(r, "10/1") for r in commands}
    assert baseline["go"] == baseline["rust"]
    writer = subprocess.Popen(["/tmp/go-probe", "-test.run=^TestOverwriteProbe$"],
                              env=dict(env, PHASE="write"), stdin=subprocess.PIPE)
    try:
        for phase in ("removed", "empty"):
            deadline = time.monotonic() + 30
            while not Path(env["MARK"] + phase).exists():
                assert writer.poll() is None and time.monotonic() < deadline
                time.sleep(0.02)
            if phase == "removed":
                assert not target.exists()
                saved = {r: page(r, "9/1") for r in commands}
                assert saved["go"] == saved["rust"]
                for r in commands:
                    page(r, "missing", pin=True)
                    page(r, "missing", baseline[r])
                assert not target.exists() and older.read_bytes() == previous
            else:
                assert target.read_bytes() == b""
            assert writer.poll() is None
            writer.stdin.write(b"x")
            writer.stdin.flush()
        assert writer.wait(timeout=20) == 0
    finally:
        if writer.poll() is None:
            writer.kill()
            writer.wait()
    assert target.read_bytes() == original and older.read_bytes() == previous
    for origin in commands:
        for reader in commands:
            finish(reader, 9, saved[origin])
            finish(reader, 10, baseline[origin])
            print("resumed", origin, reader, "gap=9/1,9/2,9/3 baseline=10/1,10/2,10/3", flush=True)
    for reader in commands:
        for pin in (False, True):
            finish(reader, 10, page(reader, "10/1", pin=pin), pin)
            print("fresh", reader, "pin", pin, "10/1,10/2,10/3", flush=True)


with tempfile.TemporaryDirectory() as directory:
    compare(Path(directory))
