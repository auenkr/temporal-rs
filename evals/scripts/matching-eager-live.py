"""Insert a bounded pause after item zero in disposable Actions builds only."""
import json
import os
from pathlib import Path

assert os.environ["GITHUB_ACTIONS"] == "true"
temp = Path(os.environ["RUNNER_TEMP"])
gate = temp / "eager"
gate.mkdir()
with open(os.environ["GITHUB_ENV"], "a") as env:
    print(f"EAGER_BARRIER={gate}", file=env)


def insert(source, anchor, code):
    assert source.count(anchor) == 1, anchor
    return source.replace(anchor, anchor + code.replace("GATE", str(gate)))


go = Path("go/service/matching/task_queue_partition_manager.go").resolve()
source = insert(go.read_text(), "import (", '\n\t"os"')
patched = temp / "eager.go"
patched.write_text(insert(source, "GrantedCount: granted,\n\t\t}", """
        if len(items) == 4 && index == 0 {
            if err := os.WriteFile("GATE/ready", nil, 0600); err != nil { panic(err) }
            deadline := time.Now().Add(35*time.Second)
            for {
                if _, err := os.Stat("GATE/release"); err == nil { break }
                if time.Now().After(deadline) { panic("eager release timeout") }
                time.Sleep(10*time.Millisecond)
            }
        }"""))
(temp / "eager.json").write_text(json.dumps({"Replace": {str(go): str(patched)}}))

rust = Path("rust/crates/temporal-matching/src/eager.rs")
rust.write_text(insert(rust.read_text(), "outcomes.backlog += i64::from(item.count);\n        }", """
        if items.len() == 4 && index == 0 {
            std::fs::write("GATE/ready", []).unwrap();
            let start = std::time::Instant::now();
            tokio::task::block_in_place(|| while !std::path::Path::new("GATE/release").exists() {
                assert!(start.elapsed().as_secs() < 35, "eager release timeout");
                std::thread::sleep(std::time::Duration::from_millis(10));
            });
        }"""))
