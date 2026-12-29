"""Hold only a named first delivery after Go History has recorded its start."""
import json
import os
from pathlib import Path

assert os.environ["GITHUB_ACTIONS"] == "true"
root = Path(os.environ["RUNNER_TEMP"])
source = Path("go/service/history/handler.go").resolve()
text = source.read_text().replace('import (', 'import (\n "os"\n "path/filepath"\n "strings"', 1)
for kind in ("Workflow", "Activity"):
    anchor = f"response, err := engine.Record{kind}TaskStarted(ctx, request)"
    assert text.count(anchor) == 1
    text = text.replace(anchor, anchor + """
    if err == nil {
        id := request.GetPollRequest().GetIdentity()
        if strings.HasPrefix(id, "arrival-") && filepath.Base(id) == id {
            dir := filepath.Join("/tmp", id)
            if _, armed := os.Stat(dir + "/armed"); armed == nil {
                value := fmt.Sprintf("%s %s %d", request.GetWorkflowExecution().GetWorkflowId(), request.GetWorkflowExecution().GetRunId(), request.GetScheduledEventId())
                if err := os.WriteFile(dir+"/pending", []byte(value), 0600); err != nil { return nil, err }
                if err := os.Rename(dir+"/pending", dir+"/started"); err != nil { return nil, err }
                end := time.Now().Add(12*time.Second)
                for {
                    if _, err := os.Stat(dir+"/release"); err == nil { break }
                    if time.Now().After(end) { return nil, fmt.Errorf("arrival barrier timeout") }
                    time.Sleep(5*time.Millisecond)
                }
                if err := os.WriteFile(dir+"/released", []byte(value), 0600); err != nil { return nil, err }
            }
        }
    }
""")
overlay = root / "arrival-handler.go"
overlay.write_text(text)
(root / "arrival.json").write_text(json.dumps({"Replace": {str(source): str(overlay)}}))
