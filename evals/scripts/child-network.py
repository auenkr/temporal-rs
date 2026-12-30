"""Route just the History child-completion method through a loopback relay."""
import json
import os
from pathlib import Path

if os.getenv("GITHUB_ACTIONS") != "true" or os.getenv("REAPPLY_CHILD_NETWORK") != "true":
    raise SystemExit("requires isolated child network job")
root = Path(os.environ["RESULTS"]).resolve()
(root / "child-net").mkdir()
overlay = {}


def instrument(path, site, change):
    path = Path(path).resolve()
    text = path.read_text()
    if text.count(site) != 1:
        raise SystemExit(f"unexpected call site in {path}")
    out = path
    if path.suffix == ".go":
        out = root / path.name
        overlay[str(path)] = str(out)
    out.write_text(text.replace(site, change.replace("@OUT@", str(root / "child-net"))))


site = "response, err = client.RecordChildExecutionCompleted(ctx, request, opts...)"
instrument("go/client/history/client_gen.go", site, '''
        client = c.connections.getOrCreateClientConn(rpcAddress("127.0.0.1:18989")).grpcClient
        ''' + site)
site = "unary(&connection, method, call, timeout).await"
instrument("rust/crates/temporal-client/src/history.rs", site, '''
                let connection = if method.ends_with("/RecordChildExecutionCompleted") {
                    self.redirector.pool.get("127.0.0.1:18989")?
                } else { connection };
                ''' + site)

# Observe the normal transfer executor result without changing error handling.
site = "ChildFirstExecutionRunId: firstRunID,\n\t\t})"
go = "go/service/history/transfer_queue_active_task_executor.go"
instrument(go, site, site + '''
        path := fmt.Sprintf("@OUT@/%s.%d.%d", workflowExecution.RunId, os.Getpid(), task.GetTaskID())
        file, writeErr := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
        if writeErr != nil { panic(writeErr) }
        fmt.Fprintf(file, "%T %v\\n", err, err)
        file.Close()
''')
generated = root / Path(go).name
generated.write_text(generated.read_text().replace("import (", 'import (\n"os"', 1))
(root / "child-overlay.json").write_text(json.dumps({"Replace": overlay}))
site = """CloseTransfer::Notify(req) => self
                        .history
                        .record_child_execution_completed(tonic::Request::new(*req))
                        .await
                        .map(drop),"""
instrument("rust/crates/temporal-server/src/services/history/transfer.rs", site, '''
                    CloseTransfer::Notify(req) => {
                        use std::io::Write;
                        let run = req.child_execution.as_ref().unwrap().run_id.clone();
                        let answer = self.history.record_child_execution_completed(tonic::Request::new(*req)).await.map(drop);
                        let path = format!("@OUT@/{run}.{}.{}", std::process::id(), task.task_id);
                        let mut file = std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap();
                        writeln!(file, "{:?}", answer).unwrap();
                        answer
                    },''')
