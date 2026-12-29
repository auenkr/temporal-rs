"""Pause the first start before History and observe its real error unchanged."""
import json
import os
from pathlib import Path

assert os.environ["GITHUB_ACTIONS"] == os.environ["MATCHING_CANCEL_REJECT"] == "true"
root = Path(os.environ["RUNNER_TEMP"])
source = Path("go/service/history/handler.go").resolve()
text = source.read_text().replace('import (', 'import (\n "os"\n "path/filepath"\n "strings"', 1)
for kind in ("Workflow", "Activity"):
    anchor = f"response, err := engine.Record{kind}TaskStarted(ctx, request)"
    assert text.count(anchor) == 1
    text = text.replace(anchor, """
    id := request.GetPollRequest().GetIdentity()
    dir := filepath.Join("/tmp", id)
    armed := false
    witness := fmt.Sprintf("%s %s %d", request.GetWorkflowExecution().GetWorkflowId(), request.GetWorkflowExecution().GetRunId(), request.GetScheduledEventId())
    if strings.HasPrefix(id, "arrival-") && filepath.Base(id) == id {
        if _, stat := os.Stat(dir + "/armed"); stat == nil {
            armed = true
            if err := os.WriteFile(dir+"/pending", []byte(witness), 0600); err != nil { return nil, err }
            if err := os.Rename(dir+"/pending", dir+"/started"); err != nil { return nil, err }
            end := time.Now().Add(12*time.Second)
            for {
                if _, err := os.Stat(dir+"/release"); err == nil { break }
                if time.Now().After(end) { return nil, fmt.Errorf("rejection barrier timeout") }
                time.Sleep(5*time.Millisecond)
            }
        }
    }
    """ + anchor + """
    if armed {
        var missing *serviceerror.NotFound
        if errors.As(err, &missing) && missing.Error() == "workflow execution already completed" {
            if writeErr := os.WriteFile(dir+"/rejected", []byte(witness), 0600); writeErr != nil { return nil, writeErr }
        }
    }
""")
overlay = root / "reject-handler.go"
overlay.write_text(text)
(root / "reject.json").write_text(json.dumps({"Replace": {str(source): str(overlay)}}))
