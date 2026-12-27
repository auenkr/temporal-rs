import json
import os
from pathlib import Path

temp = Path(os.environ["RUNNER_TEMP"])
source = Path("go/service/history/timer_queue_active_task_executor.go").resolve()
target = temp / source.name
text = source.read_text()
anchor = "\ttask *tasks.ChasmTaskPure,\n) error {\n"
assert text.count(anchor) == 1
gate = '''\tif os.Getenv("DBNAME") == "global_active" && strings.HasPrefix(task.GetWorkflowID(), "promote-timeout-") {
        select {
        case <-ctx.Done():
            return ctx.Err()
        case <-time.After(12 * time.Second):
            return serviceerror.NewUnavailable("deferred original owner timer; recheck ownership")
        }
    }
'''
target.write_text(text.replace('"fmt"', '"fmt"\n\t"os"\n\t"strings"', 1).replace(anchor, anchor + gate))
(temp / "child.json").write_text(json.dumps({"Replace": {str(source): str(target)}}))
