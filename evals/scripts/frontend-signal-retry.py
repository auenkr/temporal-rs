"""Inject one retryable error after a successful History reply in each armed call."""
import json
import os
from pathlib import Path

if os.getenv('GITHUB_ACTIONS') != 'true' or os.getenv('EVALS_SIGNAL_RETRY_IDS') != 'true':
    raise SystemExit('Actions fixture only')
log = json.dumps(str(Path(os.environ['RUNNER_TEMP']) / 'signal-attempts'))


def patch(file, old, new):
    path = Path(file)
    source = path.read_text()
    if source.count(old) != 1:
        raise SystemExit(f'unexpected site {old}')
    path.write_text(source.replace(old, new.replace('ATTEMPTS', log)))


go = 'go/service/frontend/workflow_handler.go'
rust = 'rust/crates/temporal-frontend/src/workflow_handler/executions.rs'
patch(go, 'import (\n', 'import (\n    "os"\n')
for method in ('SignalWorkflowExecution', 'SignalWithStartWorkflowExecution'):
    anchor = 'return &workflowservice.' + method + 'Response{'
    patch(go, anchor, '''if data, e := os.ReadFile(ATTEMPTS); e == nil {
        if e = os.WriteFile(ATTEMPTS, append(data, []byte(request.RequestId+"\\n")...), 0600); e != nil { panic(e) }
        if len(data) == 0 { return nil, serviceerror.NewUnavailable("lost signal reply") }
    }
    ''' + anchor)
    anchor = 'let request = history::' + method + 'Request {'
    patch(rust, anchor, 'let probe_id = request.request_id.clone();\n        ' + anchor)
    anchor = 'Ok(' + method + 'Response {'
    patch(rust, anchor, '''if let Ok(data) = std::fs::read_to_string(ATTEMPTS) {
            std::fs::write(ATTEMPTS, format!("{data}{probe_id}\\n")).unwrap();
            if data.is_empty() { return Err(Status::unavailable("lost signal reply")); }
        }
        ''' + anchor)
