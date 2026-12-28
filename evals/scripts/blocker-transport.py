"""Observe the existing Go Frontend History channel without initiating connections."""
import json
from pathlib import Path
import sys

out = Path(sys.argv[1])
source = Path('api/historyservice/v1/service_grpc.pb.go').resolve()
text = source.read_text()
anchor = 'return &historyServiceClient{cc}'
assert text.count(anchor) == 1 and text.count('import (') == 1
text = text.replace('import (', '''import (
    "os"
    "fmt"
    "time"
    "google.golang.org/grpc/connectivity"''').replace(anchor, '''if conn, ok := cc.(*grpc.ClientConn); ok && os.Getenv("EVALS_BLOCKER_TRACE") == "1" {
        go observeHistoryState(conn)
        cc = blockerConn{conn}
    }
    ''' + anchor)
trace = r'''
func observeHistoryState(conn *grpc.ClientConn) {
    for {
        state := conn.GetState()
        fmt.Fprintf(os.Stderr, "blocker-channel at=%s conn=%p target=%s state=%s\n", time.Now().UTC().Format(time.RFC3339Nano), conn, conn.Target(), state)
        if state == connectivity.Shutdown || !conn.WaitForStateChange(context.Background(), state) { return }
    }
}

type blockerConn struct { *grpc.ClientConn }

func (c blockerConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
    r, ok := args.(*GetWorkflowExecutionHistoryRequest)
    if !ok { return c.ClientConn.Invoke(ctx, method, args, reply, opts...) }
    start, state := time.Now().UTC(), c.GetState()
    err := c.ClientConn.Invoke(ctx, method, args, reply, opts...)
    fmt.Fprintf(os.Stderr, "blocker-rpc start=%s end=%s conn=%p run=%s state=%s code=%s\n", start.Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano), c.ClientConn, r.GetRequest().GetExecution().GetRunId(), state, status.Code(err))
    return err
}
'''
dest = out / 'blocker-grpc.go'
dest.write_text(text + trace)
(out / 'blocker.json').write_text(json.dumps({'Replace': {str(source): str(dest)}}))
