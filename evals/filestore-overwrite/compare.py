"""Disposable runner only. Pause the actual writers at checked source boundaries."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

here = Path(__file__).resolve().parent
go = Path("go/common/archiver/filestore")
rust = Path("rust/crates/temporal-common")


def inject(path, target, replacement):
    source = path.read_text()
    assert source.count(target) == 1, target
    path.write_text(source.replace(target, replacement))


def prepare():
    fixture = here.parent / "archival/testdata/history_test.go"
    (go / "overwrite_test.go").write_text(fixture.read_text() + (here / "probe.go.txt").read_text())
    shutil.copy(Path("rust/evals/filestore-overwrite/probe.rs"), rust / "tests/overwrite.rs")
    util = go / "util.go"
    inject(util, "func writeFile(", '''func barrier(phase string) {
        if os.Getenv("PHASE") == "write" {
            if err := os.WriteFile(os.Getenv("MARK") + phase, nil, 0600); err != nil { panic(err) }
            if _, err := os.Stdin.Read(make([]byte, 1)); err != nil { panic(err) }
        }
    }

    func writeFile(''')
    inject(util, "f, err := os.Create(filepath)", 'barrier("removed")\n f, err := os.Create(filepath)')
    inject(util, "if _, err = f.Write(data);", 'barrier("empty")\n if _, err = f.Write(data);')
    persist = "file.persist(directory.join(name)).map_err(internal)?;"
    inject(rust / "src/archival.rs", persist, '''
    let barrier = |phase: &str| {
        use std::io::Read;
        std::fs::write(std::env::var("MARK").unwrap() + phase, []).unwrap();
        std::io::stdin().read_exact(&mut [0u8]).unwrap();
    };
    barrier("staged");
    ''' + persist + '''
    barrier("published");''')


def compare(tmp):
    seed = tmp / "seed"
    seed.mkdir()
    subprocess.run(["/tmp/go-probe", "-test.run=^TestRust(HistoryPage|Visibility)$"],
                   env=dict(os.environ, ARCHIVE_DIR=str(seed)), check=True)
    for file in (seed / "ns").glob("*.visibility"):
        if json.loads(file.read_bytes())["runId"] != "run":
            file.unlink()
    assert len(list((seed / "ns").glob("*.visibility"))) == 1
    commands = {"go": ["/tmp/go-probe", "-test.v", "-test.run=^TestOverwriteProbe$"],
                "rust": [sys.argv[1], "--exact", "probe", "--nocapture"]}
    for writer, phases in [("go", ["removed", "empty"]), ("rust", ["staged", "published"])]:
        for kind in ["history", "visibility"]:
            root = tmp / (writer + kind)
            shutil.copytree(seed, root)
            env = dict(os.environ, ROOT=str(root), SEED=str(seed), KIND=kind, MARK=str(root) + "-")

            def readers(phase):
                for reader, command in commands.items():
                    print(writer, kind, phase, reader, flush=True)
                    result = subprocess.run(command, env=dict(env, PHASE=phase), timeout=20,
                                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
                    print(result.stdout, flush=True)
                    result.check_returncode()
                    assert ("--- PASS: TestOverwriteProbe" if reader == "go" else "1 passed") in result.stdout

            readers("baseline")
            proc = subprocess.Popen(commands[writer], env=dict(env, PHASE="write"), stdin=subprocess.PIPE)
            try:
                for phase in phases:
                    deadline = time.monotonic() + 30
                    while not Path(env["MARK"] + phase).exists():
                        assert proc.poll() is None and time.monotonic() < deadline, phase
                        time.sleep(0.02)
                    readers(phase)
                    assert proc.poll() is None
                    proc.stdin.write(b"x")
                    proc.stdin.flush()
                assert proc.wait(timeout=20) == 0
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
            readers("final")
    print("32 reader checks passed at controlled boundaries")


if sys.argv[1] == "prepare":
    prepare()
else:
    with tempfile.TemporaryDirectory() as directory:
        compare(Path(directory))
