import json
import os
from pathlib import Path


if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("EVALS_SCENARIO") != "history_heartbeat_dispatch":
    raise SystemExit("requires disposable heartbeat comparison")


def after(source, anchor, observation):
    if source.count(anchor) != 1:
        raise RuntimeError("expected exactly one heartbeat counter site: " + anchor)
    return source.replace(anchor, anchor + "\n" + observation)


temp = Path(os.environ["RUNNER_TEMP"])
overlay = temp / "whn.json"
mapping = json.loads(overlay.read_text())
original = Path("go/service/history/api/updateworkflow/api.go").resolve()
patched = temp / "whn-update.go"
go = original.read_text()
cache = Path("rust/crates/temporal-history/src/workflow/cache.rs")
rust = cache.read_text()
for suffix, definition, marker in [
    ("BufferedInput", "BUFFERED_INPUT", "WHN_UPDATE_BUFFERED"),
    ("EstimatedFirstBufferedInput", "ESTIMATED_FIRST_BUFFERED_INPUT", "WHN_UPDATE_FIRST"),
]:
    go = after(go, f"metrics.WorkflowHeartbeatNotification{suffix}.With(handler).Record(1)",
               'if namespaceName == "whn-enabled" || namespaceName == "whn-withdraw" || namespaceName == "whn-deadline" { println("' + marker + '") }')
    start = "defs::WORKFLOW_HEARTBEAT_NOTIFICATION_" + definition
    if rust.count(start) != 1:
        raise RuntimeError("unexpected counter definition count: " + start)
    end = ".record_with(1, &tags);"
    offset = rust.index(start)
    anchor = rust[offset:rust.index(end, offset) + len(end)]
    if "".join(anchor.split()) != start + ".with(metrics).record_with(1,&tags);":
        raise RuntimeError("unexpected counter call: " + start)
    rust = after(rust, anchor, 'if event == "UpdateAdmitted" && matches!(state.namespace().name(), "whn-enabled" | "whn-withdraw" | "whn-deadline") { eprintln!("' + marker + '"); }')

patched.write_text(go)
mapping["Replace"][str(original)] = str(patched)
overlay.write_text(json.dumps(mapping))
cache.write_text(rust)
