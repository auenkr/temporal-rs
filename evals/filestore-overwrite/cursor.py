"""Save exact page-one tokens inside a Go removal gap and resume after publication."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time


def compare(tmp):
    root = tmp / "archive"
    root.mkdir()
    subprocess.run(["/tmp/go-probe", "-test.run=^TestRustVisibility$"],
                   env=dict(os.environ, ARCHIVE_DIR=str(root)), check=True)
    files = sorted((root / "filters").glob("*.visibility"), reverse=True)
    expected = [json.loads(p.read_bytes())["runId"] for p in files]
    assert len(files) == 10 and set(expected) == {f"run-{i}" for i in range(10)}
    target = files[2]
    original = target.read_bytes()
    env = dict(os.environ, ROOT=str(root), MARK=str(tmp / "mark"), TARGET=target.name,
               INPUT=str(tmp / "in"), IDS=str(tmp / "ids"), OUTPUT=str(tmp / "out"))
    commands = {"go": ["/tmp/go-probe", "-test.run=^TestCursorProbe$"],
                "rust": [sys.argv[1], "--exact", "cursor"]}

    def page(reader, size, token):
        Path(env["INPUT"]).write_bytes(token)
        for key in ("IDS", "OUTPUT"):
            Path(env[key]).unlink(missing_ok=True)
        subprocess.run(commands[reader], env=dict(env, SIZE=str(size)), check=True,
                       timeout=15, stdout=subprocess.DEVNULL)
        ids = json.loads(Path(env["IDS"]).read_bytes())
        out = Path(env["OUTPUT"]).read_bytes()
        assert len(ids) <= size and bool(out) == (len(ids) == size)
        print(reader, size, token.hex(), ids, out.hex(), flush=True)
        return ids, out

    def scan(reader, size, token=b""):
        result = []
        for _ in range(7):
            ids, token = page(reader, size, token)
            result.extend(ids)
            if not token:
                return result
        raise AssertionError("cursor did not terminate")

    for reader in commands:
        assert scan(reader, 2) == expected
    print("baseline", expected, "rewrite", expected[2], flush=True)
    saved = {}
    writer = subprocess.Popen(commands["go"], env=dict(env, PHASE="write"), stdin=subprocess.PIPE)
    try:
        for phase in ("removed", "empty"):
            deadline = time.monotonic() + 30
            while not Path(env["MARK"] + phase).exists():
                assert writer.poll() is None and time.monotonic() < deadline
                time.sleep(0.02)
            if phase == "removed":
                assert not target.exists()
                for size in (2, 3):
                    for reader in commands:
                        ids, token = page(reader, size, b"")
                        assert ids == (expected[:2] + expected[3:])[:size] and token
                        saved[reader, size] = ids, token
                    assert saved["go", size] == saved["rust", size]
                assert not target.exists()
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
    assert target.read_bytes() == original

    for (origin, size), (prefix, token) in saved.items():
        for reader in commands:
            resumed = prefix + scan(reader, size, token)
            assert resumed == (expected if size == 2 else expected[:2] + expected[3:])
            print("continued", origin, reader, size, resumed, "missing", sorted(set(expected) - set(resumed)))
    for reader in commands:
        fresh = scan(reader, 2)
        assert fresh == expected
        print("reconciled", reader, fresh)


with tempfile.TemporaryDirectory() as directory:
    compare(Path(directory))
