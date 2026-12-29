"""Fail named starts before mutation, preserving the original Matching clients."""
import json
import os
from pathlib import Path

assert os.environ["GITHUB_ACTIONS"] == os.environ["MATCHING_CANCEL_TRANSIENT"] == "true"
root = Path(os.environ["RUNNER_TEMP"])
source = Path("go/service/history/handler.go").resolve()
text = source.read_text().replace('import (', 'import (\n "os"\n "path/filepath"\n "strings"', 1)
for kind in ("Workflow", "Activity"):
    anchor = f"response, err := engine.Record{kind}TaskStarted(ctx, request)"
    assert text.count(anchor) == 1
    text = text.replace(anchor, """
    id := request.GetPollRequest().GetIdentity()
    if strings.HasPrefix(id, "arrival-") && filepath.Base(id) == id {
        dir := filepath.Join("/tmp", id)
        if _, stat := os.Stat(dir + "/armed"); stat == nil {
            witness := fmt.Sprintf("%s %s %d", request.GetWorkflowExecution().GetWorkflowId(), request.GetWorkflowExecution().GetRunId(), request.GetScheduledEventId())
            for i := 0; ; i++ {
                f, err := os.OpenFile(fmt.Sprintf("%s/start-%d", dir, i), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
                if os.IsExist(err) { continue }
                if err != nil { return nil, err }
                _, err = fmt.Fprintf(f, "%s %s", witness, request.GetRequestId())
                f.Close()
                if err != nil { return nil, err }
                if i == 0 { return nil, serviceerror.NewUnavailable("evals transient History start") }
                if i == 2 {
                    if err := os.WriteFile(dir+"/started", []byte(witness), 0600); err != nil { return nil, err }
                    end := time.Now().Add(8*time.Second)
                    for {
                        if _, err := os.Stat(dir+"/release"); err == nil { break }
                        if time.Now().After(end) { return nil, fmt.Errorf("transient barrier timeout") }
                        time.Sleep(5*time.Millisecond)
                    }
                    if err := os.WriteFile(dir+"/released", []byte(witness), 0600); err != nil { return nil, err }
                }
                return nil, &serviceerror.ResourceExhausted{
                    Cause: enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW,
                    Scope: enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
                    Message: "evals busy workflow",
                }
            }
        }
    }
    """ + anchor)
overlay = root / "transient-handler.go"
overlay.write_text(text)
(root / "transient.json").write_text(json.dumps({"Replace": {str(source): str(overlay)}}))
