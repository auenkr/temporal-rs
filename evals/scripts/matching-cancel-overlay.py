"""Inject one leaf error in the disposable Go peer without modifying the root."""
import json
import os
from pathlib import Path

assert os.environ["GITHUB_ACTIONS"] == "true"
root = Path(os.environ["RUNNER_TEMP"])
source = Path("go/service/matching/handler.go").resolve()
text = source.read_text()
anchor = "return h.engine.CancelOutstandingWorkerPollsPartition(ctx, request)"
assert text.count(anchor) == 1
text = text.replace('import (', '''import (
    "os"
    "strconv"
    "go.temporal.io/api/serviceerror"
''', 1)
hook = """
if os.Getenv("MATCHING_GRPC_PORT") == "7335" {
    path := "/tmp/evals-cancel-" + strconv.Itoa(os.Getpid())
    if key, err := os.ReadFile(path + ".armed"); err == nil && len(request.Workers) == 1 && string(key) == request.Workers[0].WorkerInstanceKey {
        raw, err := proto.Marshal(request)
        if err != nil { return nil, err }
        f, err := os.OpenFile(path + ".request", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
        if err != nil { return nil, err }
        defer f.Close()
        if _, err := f.Write(raw); err != nil { return nil, err }
        return nil, serviceerror.NewInvalidArgument("evals injected remote cancellation failure")
    }
}
"""
if os.environ.get("MATCHING_CANCEL_LOST_REPLY") == "true":
    hook = """
if os.Getenv("MATCHING_GRPC_PORT") == "7335" {
    path := "/tmp/evals-cancel-" + strconv.Itoa(os.Getpid())
    if key, err := os.ReadFile(path + ".armed"); err == nil && len(request.Workers) == 1 && string(key) == request.Workers[0].WorkerInstanceKey {
        resp, err := h.engine.CancelOutstandingWorkerPollsPartition(ctx, request)
        if err != nil { return nil, err }
        raw, err := proto.Marshal(request)
        if err != nil { return nil, err }
        reply, err := proto.Marshal(resp)
        if err != nil { return nil, err }
        for i := 0; ; i++ {
            base := path + "." + strconv.Itoa(i)
            f, err := os.OpenFile(base + ".request", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
            if os.IsExist(err) { continue }
            if err != nil { return nil, err }
            defer f.Close()
            if _, err := f.Write(raw); err != nil { return nil, err }
            if err := os.WriteFile(base + ".reply", reply, 0600); err != nil { return nil, err }
            if i == 0 {
                return nil, serviceerror.NewUnavailable("evals lost cancellation reply after apply")
            }
            return resp, nil
        }
    }
}
"""
overlay = root / "cancel-handler.go"
overlay.write_text(text.replace(anchor, hook + anchor))
(root / "cancel.json").write_text(json.dumps({"Replace": {str(source): str(overlay)}}))
