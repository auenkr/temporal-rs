"""Build-only Go overlay. Hold the reply after Matching has accepted the task."""
import json
from pathlib import Path
import sys

out = Path(sys.argv[1])
source = Path("service/matching/handler.go").resolve()
target = out / "handler.go"
handler = source.read_text().replace('import (', 'import (\n "os"\n "path/filepath"\n "strings"\n', 1)
needle = "assignedBuildId, syncMatch, err := h.engine.AddWorkflowTask(ctx, request)"
assert handler.count(needle) == 1
body = """
    if dir := os.Getenv("QUEUE_CRASH_DIR"); dir != "" && err == nil &&
        strings.Contains(request.GetTaskQueue().GetName(), "crash-") && request.GetForwardInfo() == nil {
        phase := "accepted"
        if _, statErr := os.Stat(filepath.Join(dir, "restart")); statErr == nil {
            phase = "redelivered"
        }
        if writeErr := os.WriteFile(filepath.Join(dir, phase), []byte(request.GetExecution().GetRunId()), 0600); writeErr != nil {
            return nil, writeErr
        }
        if phase == "accepted" {
            <-ctx.Done()
            return nil, ctx.Err()
        }
    }
"""
target.write_text(handler.replace(needle, needle + body))
(out / "overlay.json").write_text(json.dumps({"Replace": {str(source): str(target)}}))
