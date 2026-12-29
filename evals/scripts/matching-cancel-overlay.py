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
overlay = root / "cancel-handler.go"
overlay.write_text(text.replace(anchor, hook + anchor))
(root / "cancel.json").write_text(json.dumps({"Replace": {str(source): str(overlay)}}))
