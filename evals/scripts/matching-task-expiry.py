"""Change only the timeout on the History-to-Matching test request."""
import json
from pathlib import Path
import sys

out = Path(sys.argv[1])
source = Path("service/history/transfer_queue_task_executor_base.go").resolve()
text = source.read_text()
needle = "durationpb.New(activityScheduleToStartTimeout)"
assert text.count(needle) == 1
replacement = """func() *durationpb.Duration {
            if taskQueue.GetName() != "" && strings.HasPrefix(taskQueue.GetName(), "expiry-at-") {
                switch {
                case strings.HasPrefix(task.WorkflowID, "expired-"):
                    return durationpb.New(-time.Second)
                case strings.HasPrefix(task.WorkflowID, "zero-"):
                    return durationpb.New(0)
                case strings.HasPrefix(task.WorkflowID, "absent-"):
                    return nil
                }
            }
            return durationpb.New(activityScheduleToStartTimeout)
        }()"""
assert '"strings"' not in text
patched = out / source.name
patched.write_text(text.replace(needle, replacement).replace('import (', 'import (\n\t"strings"', 1))
(out / "matching-task-expiry.json").write_text(json.dumps({"Replace": {str(source): str(patched)}}))
