"""Actions-only child start boundary: retry before send and repeat one successful RPC."""
import json
import os
from pathlib import Path

if os.getenv("GITHUB_ACTIONS") != "true" or os.getenv("REAPPLY_CHILD_PRE") != "true":
    raise SystemExit("requires isolated child pre-transfer eval")

root = Path(os.environ["RESULTS"]).resolve()
gate = root / "child-pre"
gate.mkdir()
go = Path("go/service/history/transfer_queue_active_task_executor.go").resolve()
rust = Path("rust/crates/temporal-server/src/services/history/transfer.rs")
go_site = "response, err := t.historyRawClient.StartWorkflowExecution(ctx, request)"
rust_site = "Some(ChildTransfer::Start(request)) => {"
result = "api.child_started(task, response.into_inner()).await?"
source, peer = go.read_text(), rust.read_text()
if source.count(go_site) != 1 or peer.count(rust_site) != 1 or peer.count(result) != 1:
    raise SystemExit("unexpected child transfer code")

start = r'''
    hold := "@DIR@/" + params.task.RunID
    if _, statErr := os.Stat(hold); statErr == nil {
        if err := os.WriteFile(fmt.Sprintf("%s.%d", hold, os.Getpid()), []byte(startRequest.RequestId), 0600); err != nil {
            return "", nil, err
        }
        return "", nil, serviceerror.NewUnavailable("child transfer held")
    }
    @SEND@
    if err == nil {
        again, dupErr := t.historyRawClient.StartWorkflowExecution(ctx, request)
        if dupErr != nil { return "", nil, dupErr }
        if err := os.WriteFile(hold+".reply", []byte(response.RunId+" "+again.RunId+" "+startRequest.RequestId), 0600); err != nil {
            return "", nil, err
        }
    }
'''
source = source.replace('import (', 'import (\n"os"', 1)
overlay = root / "child-pre.go"
overlay.write_text(source.replace(go_site, start.replace("@DIR@", str(gate)).replace("@SEND@", go_site)))
(root / "child-overlay.json").write_text(json.dumps({"Replace": {str(go): str(overlay)}}))

before = r'''
                    let hold = format!("@DIR@/{}", task.workflow_key.run_id);
                    let id = request.start_request.as_ref().unwrap().request_id.clone();
                    if std::path::Path::new(&hold).exists() {
                        std::fs::write(format!("{hold}.{}", std::process::id()), &id).unwrap();
                        return Err(Error::unavailable("child transfer held").into());
                    }
                    let duplicate = request.clone();
'''
after = r'''
                    let again = self.history.start_workflow_execution(tonic::Request::new(*duplicate))
                        .await.map_err(ServiceError::from)?.into_inner();
                    std::fs::write(format!("{hold}.reply"), format!("{} {} {}", response.get_ref().run_id, again.run_id, id)).unwrap();
'''
rust.write_text(peer.replace(rust_site, rust_site + before.replace("@DIR@", str(gate))).replace(result, after + result))
