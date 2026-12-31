"""Fail before mutation or lose the successful response on the first owner."""
import json
import os
from pathlib import Path


scenario = os.environ.get("EVALS_SCENARIO")
if os.environ.get("GITHUB_ACTIONS") != "true" or scenario not in (
    "scheduler_delivery_retry", "scheduler_delivery_lost_ack", "scheduler_delivery_terminal",
    "scheduler_delivery_repeated",
):
    raise RuntimeError("requires the isolated scheduler delivery retry job")
lost_ack = scenario == "scheduler_delivery_lost_ack"
terminal = scenario == "scheduler_delivery_terminal"

out = Path(os.environ["RUNNER_TEMP"])
go = Path("service/history/handler.go").resolve()
source = go.read_text()
anchor = "componentRefBytes := request.GetCompletion().GetComponentRef()"
if lost_ack:
    anchor = "return &historyservice.CompleteNexusOperationChasmResponse{}, nil"
if source.count(anchor) != 1 or source.count("import (") != 1:
    raise RuntimeError("unexpected Go History handler")
source = source.replace("import (", 'import (\n\t"os"', 1).replace(anchor, '''
    if key := os.Getenv("EVALS_UNAVAILABLE_COMPLETION"); key != "" && request.GetCompletion().GetRequestId() == key {
        fmt.Fprintln(os.Stderr, "scheduler receiver unavailable", key)
        return nil, serviceerror.NewUnavailable("scheduler receiver unavailable")
    }
    ''' + anchor)
if lost_ack:
    source = source.replace("scheduler receiver unavailable", "scheduler committed response lost")
elif terminal:
    source = source.replace('serviceerror.NewUnavailable("scheduler receiver unavailable")',
                            'serviceerror.NewInvalidArgument("scheduler receiver rejected")')
    source = source.replace("scheduler receiver unavailable", "scheduler receiver rejected")
replacement = out / "scheduler-receiver.go"
replacement.write_text(source)
(out / "scheduler-receiver.json").write_text(json.dumps({"Replace": {str(go): str(replacement)}}))

rust = Path("../rust/crates/temporal-history/src/handler/nexus.rs")
source = rust.read_text()
anchor = "let token = input.completion.unwrap_or_default();"
if source.count(anchor) != 1:
    raise RuntimeError("unexpected Rust History handler")
if lost_ack:
    source = source.replace(anchor, anchor + "\n        let callback_id = token.request_id.clone();")
    anchor = "Ok(Response::new(CompleteNexusOperationChasmResponse {}))"
    if source.count(anchor) != 1:
        raise RuntimeError("unexpected Rust completion response")
    source = source.replace(anchor, '''
        if !callback_id.is_empty()
            && std::env::var("EVALS_UNAVAILABLE_COMPLETION").as_deref() == Ok(callback_id.as_str())
        {
            eprintln!("scheduler committed response lost {}", callback_id);
            return Err(Status::unavailable("scheduler committed response lost"));
        }
        ''' + anchor)
else:
    source = source.replace(anchor, anchor + '''
        if !token.request_id.is_empty()
            && std::env::var("EVALS_UNAVAILABLE_COMPLETION").as_deref() == Ok(token.request_id.as_str())
        {
            eprintln!("scheduler receiver unavailable {}", token.request_id);
            return Err(Status::unavailable("scheduler receiver unavailable"));
        }
''')
if terminal:
    source = source.replace('Status::unavailable("scheduler receiver unavailable")',
                            'Status::invalid_argument("scheduler receiver rejected")')
    source = source.replace("scheduler receiver unavailable", "scheduler receiver rejected")
rust.write_text(source)
