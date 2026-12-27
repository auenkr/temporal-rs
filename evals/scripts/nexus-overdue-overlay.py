"""Observe real Go TCP dials separately from cached Nexus RPC failures."""
import json
from pathlib import Path
import sys

tmp = Path(sys.argv[1])
replacements = {}


def instrument(path, imports, anchor, replacement):
    src = Path(path).resolve()
    text = src.read_text()
    assert text.count(anchor) == 1
    target = tmp / src.name
    target.write_text(text.replace('import (', 'import (\n' + imports, 1).replace(anchor, replacement))
    replacements[str(src)] = str(target)


dial = 'dtrace.endNetworkDial(ndt, dialErr)'
instrument('common/rpc/grpc.go', '"fmt"\n"os"', dial, dial + r'''
    if s == "127.0.0.1:7234" {
        fmt.Fprintf(os.Stderr, "nexus-wire %d dial %v\n", time.Now().UnixNano(), dialErr)
    }''')
invoke = 'err := c.cc.Invoke(ctx, NexusOperationService_DescribeNexusOperation_FullMethodName, in, out, opts...)'
instrument('chasm/lib/nexusoperation/gen/nexusoperationpb/v1/service_grpc.pb.go',
           '"fmt"\n"os"\n"time"', invoke, r'''
    if conn, ok := c.cc.(*grpc.ClientConn); ok {
        fmt.Fprintf(os.Stderr, "nexus-wire %d invoke %p %s\n", time.Now().UnixNano(), conn, conn.GetState())
    }
    ''' + invoke + r'''
    fmt.Fprintf(os.Stderr, "nexus-wire %d result %s\n", time.Now().UnixNano(), status.Code(err))''')
(tmp / 'nexus-overdue.json').write_text(json.dumps({'Replace': replacements}))
