"""Install post-commit barriers only in disposable Actions build inputs."""
import json
import os
from pathlib import Path

if os.environ.get("GITHUB_ACTIONS") != "true":
    raise SystemExit("Actions fixture only")

root = Path(os.environ["GITHUB_WORKSPACE"])
tmp = Path(os.environ["RUNNER_TEMP"])
go = root / "go/service/history/visibility_queue_task_executor.go"
source = go.read_text()
anchor = "return t.visibilityMgr.RecordWorkflowExecutionClosed(ctx, closedRequest)"
paused = os.environ.get("LIST_PAUSED_PREACK") == "1"
if paused:
    anchor = """return t.visibilityMgr.UpsertWorkflowExecution(
			ctx,
			&manager.UpsertWorkflowExecutionRequest{
				VisibilityRequestBase: requestBase,
			},
		)"""
assert source.count(anchor) == 1
source = source.replace('import (', 'import (\n\t"os"', 1)
source = source.replace(anchor, 'if err := ' + anchor.removeprefix("return ") + r'''; err != nil {
        return err
    }
    dir := os.Getenv("EVAL_VISIBILITY_ACK_DIR")
    name := strconv.Itoa(os.Getpid()) + "-" + task.GetRunID() + "-" + strconv.FormatInt(task.GetTaskID(), 10)
    if err := os.WriteFile(dir+"/"+name, []byte("committed"), 0600); err != nil {
        return err
    }
    if _, err := os.Stat(dir+"/successor"); os.IsNotExist(err) && os.Getenv("EVAL_VISIBILITY_SOURCE") == "go" {
        select {}
    }
    return nil''')
overlay = tmp / go.name
overlay.write_text(source)
(tmp / "visibility.json").write_text(json.dumps({"Replace": {str(go): str(overlay)}}))

rust = root / "rust/crates/temporal-history/src/engine/background.rs"
source = rust.read_text()
anchor = "        } else if matches!(task.kind, TaskKind::StartVisibility { .. }) {"
if paused:
    anchor = """        }
        Ok(())
    }
}

pub(crate) fn visibility_base("""
assert source.count(anchor) == 1
source = source.replace(anchor, """            if activity {
                eval_visibility_committed(&task.workflow_key.run_id, task.task_id).await;
            }
""".replace("if activity", "if chasm.is_some()" if paused else "if activity") + anchor)
rust.write_text(source + "\n" + (root / "rust/evals/visibility_preack.rs").read_text())
