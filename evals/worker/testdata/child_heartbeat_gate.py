"""Add two barriers around the pinned Go History update in disposable Actions."""
import json
import os
from pathlib import Path

if os.environ.get("GITHUB_ACTIONS") != "true":
    raise SystemExit("requires disposable Actions checkout")

source = Path("go/service/history/api/recordactivitytaskheartbeat/api.go")
code = source.read_text()
before = "err = api.GetAndUpdateWorkflowWithNew("
after = "return &historyservice.RecordActivityTaskHeartbeatResponse{"
for anchor in ("import (", before, after):
    if code.count(anchor) != 1:
        raise SystemExit(f"unexpected pinned source at {anchor}")

# Outside the workflow lock in both orders. Fail duplicate calls for a run.
gate = """
	hold := func(order string) error {
		if token.WorkflowId != "eval-job" || request.Identity != "eval-"+order {
			return nil
		}
		base := %s + token.RunId
		f, err := os.OpenFile(base+".held", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		for {
			if _, err := os.Stat(base+".release"); err == nil || !os.IsNotExist(err) {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Millisecond):
			}
		}
	}
	if err := hold("stop-first"); err != nil {
		return nil, err
	}
	""" % json.dumps(os.environ["RUNNER_TEMP"] + "/child-hb-")
code = code.replace("import (", 'import (\n\t"os"\n\t"time"')
code = code.replace(before, gate + before)
code = code.replace(after, """if err := hold("heartbeat-first"); err != nil {
		return nil, err
	}
	""" + after)
source.write_text(code)

handler = Path('rust/crates/temporal-history/src/handler.rs')
call = 'api.record_activity_task_heartbeat(token, input).await.map(Response::new).map_err(|e| self.status(e))'
code = handler.read_text()
if code.count(call) != 1:
    raise SystemExit('unexpected Rust History heartbeat handler')
handler.write_text(code.replace(call, Path('rust/evals/child_heartbeat_gate.rs').read_text()))
