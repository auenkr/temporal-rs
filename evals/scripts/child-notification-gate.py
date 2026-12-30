"""Pause disposable Actions builds before parent delivery or after its reply."""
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
if os.getenv("REAPPLY_CHILD_ACK") == "true":
    # Preserve the RPC result and the normal transfer executor's handling of it.
    split = g.index("switch err.(type)", g.index(go_site))
    status = r'''
            reply := "unexpected"
            if err == nil { reply = "ok" }
            if _, missing := err.(*serviceerror.NotFound); missing { reply = "not-found" }
            if writeErr := os.WriteFile(fmt.Sprintf("%s.reply.%d.%d", hold, os.Getpid(), task.GetTaskID()), []byte(reply), 0600); writeErr != nil {
                return writeErr
            }
'''
    gate_code = go_gate.replace("path :=", status + "path :=")
    g = g[:split] + gate_code.replace("@DIR@", str(gate)) + g[split:]
    go_gate = ""
    start = r.index("CloseTransfer::Notify(req) => self", r.index(rust_site))
    end = r.index("CloseTransfer::Terminate(req)", start)
    call = r[start:end].split("=> ", 1)[1].strip().removesuffix(",")
    status = r'''
                        let reply = match &answer {
                            Ok(()) => "ok",
                            Err(e) if e.code() == tonic::Code::NotFound => "not-found",
                            _ => "unexpected",
                        };
                        let path = format!("{hold}.reply.{}.{}", std::process::id(), task.task_id);
                        std::fs::write(path, reply).unwrap();
'''
    pause = rust_gate[rust_gate.index("let hold ="):rust_gate.rindex("}")]
    pause = pause.replace("let marker =", status + "let marker =")
    r = r[:start] + """
                    CloseTransfer::Notify(req) => {
                        let run = req.child_execution.as_ref().unwrap().run_id.clone();
                        let answer = """ + call + ";\n" + pause.replace("@DIR@", str(gate)) + """
                        answer
                    },
""" + r[end:]
    rust_gate = ""

overlay = root / "child-transfer.go"
g = g.replace('import (', 'import (\n"os"\n"time"', 1)
overlay.write_text(g.replace(go_site, go_gate.replace("@DIR@", str(gate)) + go_site))
(root / "child-overlay.json").write_text(json.dumps({"Replace": {str(go): str(overlay)}}))
rust.write_text(r.replace(rust_site, rust_site + rust_gate.replace("@DIR@", str(gate))))
