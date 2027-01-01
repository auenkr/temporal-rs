"""Build-only overlay for the pinned Go Frontend's History RPCs."""
import json
import os
from pathlib import Path

if os.environ.get('GITHUB_ACTIONS') != 'true' or os.environ.get('MIGRATION_SQL_TRACE') != 'true':
    raise RuntimeError('expected focused SQL trace job')
root = Path(os.environ['RUNNER_TEMP'])
source = Path('api/historyservice/v1/service_grpc.pb.go').resolve()
text = source.read_text()
call = 'err := c.cc.Invoke(ctx, HistoryService_StartWorkflowExecution_FullMethodName, in, out, opts...)'
if text.count(call) != 1:
    raise RuntimeError('unexpected pinned History client')
text = text.replace('import (', 'import (\n "fmt"\n "time"\n "strings"', 1)
trace = r'''
    started := time.Now()
    deadline, _ := ctx.Deadline()
    CALL
    if req := in.GetStartRequest(); strings.HasPrefix(req.GetWorkflowId(), "sql-start-") {
        fmt.Printf("SQL History invoke request=%s start_us=%d budget_ms=%d elapsed_us=%d ctx=%v code=%s err=%v\n", req.GetRequestId(), started.UnixMicro(), deadline.Sub(started).Milliseconds(), time.Since(started).Microseconds(), ctx.Err(), status.Code(err), err)
    }
'''
overlay = root / 'history-traced.go'
overlay.write_text(text.replace(call, trace.replace('CALL', call)))
(root / 'sql-trace.json').write_text(json.dumps({'Replace': {str(source): str(overlay)}}))
