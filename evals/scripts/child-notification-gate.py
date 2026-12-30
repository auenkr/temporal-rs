"""Pause disposable Actions builds at the selected child notification boundary."""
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

replacements = {}
if os.getenv("REAPPLY_CHILD_RESPONSE") == "true":
    # Keep the sender's post-call markers. A source reply, even an error,
    # invalidates this experiment. Only the receiver blocks on success.
    send_go = r'''
        gatePath := "@DIR@/" + workflowExecution.RunId
        if _, gateErr := os.Stat(gatePath); gateErr == nil {
            path := fmt.Sprintf("%s.send.%d.%d", gatePath, os.Getpid(), task.GetTaskID())
            if err := os.WriteFile(path, []byte(fmt.Sprint(task.GetTaskID())), 0600); err != nil {
                return err
            }
        }
'''
    send_rust = r'''
                        let gate_path = format!("@DIR@/{run}");
                        if std::path::Path::new(&gate_path).exists() {
                            let path = format!("{gate_path}.send.{}.{}", std::process::id(), task.task_id);
                            std::fs::write(path, task.task_id.to_string()).unwrap();
                        }
'''
    g = g.replace(go_site, send_go.replace("@DIR@", str(gate)) + go_site)
    site = "let answer = self\n                        .history\n                        .record_child_execution_completed"
    if r.count(site) != 1:
        raise SystemExit("missing Rust child send site")
    r = r.replace(site, send_rust.replace("@DIR@", str(gate)) + site)

    handler = Path("go/service/history/handler.go").resolve()
    source = handler.read_text().replace("import (", 'import (\n"os"', 1)
    start = source.index("resp, err := engine.RecordChildExecutionCompleted(ctx, request)")
    end = source.index("return resp, nil", start)
    receive_go = r'''
        hold := "@DIR@/" + request.GetChildExecution().GetRunId()
        if _, gateErr := os.Stat(hold); gateErr == nil {
            marker := fmt.Sprintf("%s.committed.%d", hold, os.Getpid())
            if err := os.WriteFile(marker, []byte("committed"), 0600); err != nil {
                return nil, err
            }
            for {
                if _, err := os.Stat(hold); os.IsNotExist(err) { break }
                time.Sleep(10 * time.Millisecond)
            }
        }
'''
    out = root / "child-handler.go"
    out.write_text(source[:end] + receive_go.replace("@DIR@", str(gate)) + source[end:])
    replacements[str(handler)] = str(out)

    engine = Path("rust/crates/temporal-history/src/engine/child.rs")
    source = engine.read_text()
    child = "let child = req.child_execution.ok_or_else(missing_child)?;"
    success = "Ok(api::RecordChildExecutionCompletedResponse {})"
    if source.count(child) != 1 or source.count(success) != 1:
        raise SystemExit("unexpected Rust child receiver")
    source = source.replace(child, child + '\nlet hold = format!("@DIR@/{}", child.run_id);'.replace("@DIR@", str(gate)))
    receive_rust = r'''
        if std::path::Path::new(&hold).exists() {
            let marker = format!("{hold}.committed.{}", std::process::id());
            std::fs::write(marker, "committed").unwrap();
            while std::path::Path::new(&hold).exists() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }
'''
    engine.write_text(source.replace(success, receive_rust + success))

overlay = root / "child-transfer.go"
g = g.replace('import (', 'import (\n"os"\n"time"', 1)
overlay.write_text(g.replace(go_site, go_gate.replace("@DIR@", str(gate)) + go_site))
replacements[str(go)] = str(overlay)
(root / "child-overlay.json").write_text(json.dumps({"Replace": replacements}))
rust.write_text(r.replace(rust_site, rust_site + rust_gate.replace("@DIR@", str(gate))))
