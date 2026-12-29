"""Instrument only disposable Actions builds, immediately before parent delivery."""
import json
import os
from pathlib import Path

if os.getenv("GITHUB_ACTIONS") != "true" or os.getenv("REAPPLY_CHILD_CRASH") != "true":
    raise SystemExit("requires the isolated Actions child crash fixture")

root = Path(os.environ["RESULTS"]).resolve()
gate = root / "child-gate"
gate.mkdir()
go = Path("go/service/history/transfer_queue_active_task_executor.go").resolve()
rust = Path("rust/crates/temporal-server/src/services/history/transfer.rs")
go_site = "_, err := t.historyRawClient.RecordChildExecutionCompleted("
rust_site = "for action in api.prepare_parent_notification(task).await? {"
g, r = go.read_text(), rust.read_text()
if g.count(go_site) != 1 or r.count(rust_site) != 1:
    raise SystemExit("unexpected parent transfer source")

go_gate = r'''
        hold := "@DIR@/" + workflowExecution.RunId
        if _, gateErr := os.Stat(hold); gateErr == nil {
            path := fmt.Sprintf("%s.%d.%d", hold, os.Getpid(), task.GetTaskID())
            if err := os.WriteFile(path, []byte(fmt.Sprint(task.GetTaskID())), 0600); err != nil {
                return err
            }
            for {
                if _, err := os.Stat(hold); os.IsNotExist(err) { break }
                time.Sleep(10 * time.Millisecond)
            }
        }
'''
rust_gate = r'''
                if let CloseTransfer::Notify(req) = &action {
                    let run = &req.child_execution.as_ref().unwrap().run_id;
                    let hold = format!("@DIR@/{run}");
                    if std::path::Path::new(&hold).exists() {
                        let marker = format!("{hold}.{}.{}", std::process::id(), task.task_id);
                        std::fs::write(marker, task.task_id.to_string()).unwrap();
                        while std::path::Path::new(&hold).exists() {
                            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        }
                    }
                }
'''
overlay = root / "child-transfer.go"
g = g.replace('import (', 'import (\n"os"\n"time"', 1)
overlay.write_text(g.replace(go_site, go_gate.replace("@DIR@", str(gate)) + go_site))
(root / "child-overlay.json").write_text(json.dumps({"Replace": {str(go): str(overlay)}}))
rust.write_text(r.replace(rust_site, rust_site + rust_gate.replace("@DIR@", str(gate))))
