"""Lose a successful History reply inside one live Frontend handler attempt."""
import json
import os
from pathlib import Path

if os.getenv("GITHUB_ACTIONS") != "true" or os.getenv("EVALS_UPDATE_RETRY_IDS") != "true":
    raise SystemExit("Actions fixture only")
log = json.dumps(str(Path(os.environ["RUNNER_TEMP"]) / "update-attempts"))


def patch(file, old, new):
    path = Path(file)
    source = path.read_text()
    if source.count(old) != 1:
        raise SystemExit(f"unexpected site {old}")
    path.write_text(source.replace(old, new.replace("ATTEMPTS", log)))


go = "go/service/frontend/workflow_handler.go"
patch(go, 'import (\n', 'import (\n    "os"\n')
anchor = "response, err := wh.convertToMultiOperationResponse(historyResp, namespaceName)"
patch(go, anchor, '''if loseUpdateReply(request.Operations[0].GetStartWorkflow().RequestId, request.Operations[1].GetUpdateWorkflow().Request.Meta.UpdateId) {
        return nil, serviceerror.NewUnavailable("lost committed update reply")
    }
    ''' + anchor)
anchor = "return histResp.GetResponse(), nil\n}\n\nfunc (wh *WorkflowHandler) prepareUpdateWorkflowRequest("
patch(go, anchor, '''if loseUpdateReply("-", request.Request.Meta.UpdateId) {
        return nil, serviceerror.NewUnavailable("lost committed update reply")
    }
    return histResp.GetResponse(), nil
}

func loseUpdateReply(start, update string) bool {
    data, err := os.ReadFile(ATTEMPTS)
    if os.IsNotExist(err) { return false }
    if err != nil { panic(err) }
    if err := os.WriteFile(ATTEMPTS, append(data, []byte(start+" "+update+"\\n")...), 0600); err != nil { panic(err) }
    return len(data) == 0
}

func (wh *WorkflowHandler) prepareUpdateWorkflowRequest(''')

rust = "rust/crates/temporal-frontend/src/workflow_handler/updates.rs"
anchor = "let request = history::UpdateWorkflowExecutionRequest {"
patch(rust, anchor, '''let probe_id = request.request.as_ref().unwrap().meta.as_ref().unwrap().update_id.clone();
        ''' + anchor)
anchor = ".update_workflow_execution(context.call(request))\n            .await?;"
patch(rust, anchor, anchor + '''
        lose_update_reply("-", &probe_id)?;''')
anchor = "let operations = [\n            history_request::operation::Operation::StartWorkflow(start),"
patch(rust, anchor, '''let probe_start = start.start_request.as_ref().unwrap().request_id.clone();
        let probe_id = update.request.as_ref().unwrap().request.as_ref().unwrap().meta.as_ref().unwrap().update_id.clone();
        ''' + anchor)
anchor = ".map_err(rename_multi_operation)?;"
patch(rust, anchor, anchor + '''
        lose_update_reply(&probe_start, &probe_id)?;''')
anchor = 'const OPERATION: &str = "UpdateWorkflowExecution";'
patch(rust, anchor, anchor + '''
fn lose_update_reply(start: &str, update: &str) -> Result<(), Status> {
    if !std::path::Path::new(ATTEMPTS).exists() { return Ok(()); }
    let data = std::fs::read_to_string(ATTEMPTS).unwrap();
    std::fs::write(ATTEMPTS, format!("{data}{start} {update}\\n")).unwrap();
    if data.is_empty() { return Err(Status::unavailable("lost committed update reply")); }
    Ok(())
}''')
