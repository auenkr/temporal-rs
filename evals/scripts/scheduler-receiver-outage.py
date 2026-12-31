"""Reject one tracked completion on the disposable first History owner."""
import json
import os
from pathlib import Path


if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("EVALS_SCENARIO") != "scheduler_delivery_retry":
    raise RuntimeError("requires the isolated scheduler delivery retry job")

out = Path(os.environ["RUNNER_TEMP"])
go = Path("service/history/handler.go").resolve()
source = go.read_text()
anchor = "componentRefBytes := request.GetCompletion().GetComponentRef()"
if source.count(anchor) != 1 or source.count("import (") != 1:
    raise RuntimeError("unexpected Go History handler")
source = source.replace("import (", 'import (\n\t"os"', 1).replace(anchor, '''
    if key := os.Getenv("EVALS_UNAVAILABLE_COMPLETION"); key != "" && request.GetCompletion().GetRequestId() == key {
        fmt.Fprintln(os.Stderr, "scheduler receiver unavailable", key)
        return nil, serviceerror.NewUnavailable("scheduler receiver unavailable")
    }
    ''' + anchor)
replacement = out / "scheduler-receiver.go"
replacement.write_text(source)
(out / "scheduler-receiver.json").write_text(json.dumps({"Replace": {str(go): str(replacement)}}))

rust = Path("../rust/crates/temporal-history/src/handler/nexus.rs")
source = rust.read_text()
anchor = "let token = input.completion.unwrap_or_default();"
if source.count(anchor) != 1:
    raise RuntimeError("unexpected Rust History handler")
rust.write_text(source.replace(anchor, anchor + '''
        if !token.request_id.is_empty()
            && std::env::var("EVALS_UNAVAILABLE_COMPLETION").as_deref() == Ok(token.request_id.as_str())
        {
            eprintln!("scheduler receiver unavailable {}", token.request_id);
            return Err(Status::unavailable("scheduler receiver unavailable"));
        }
'''))
