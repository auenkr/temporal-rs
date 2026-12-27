"""Trace pinned Go clients using the actual peer of each History unary call."""
import json
import os
from pathlib import Path
import re
import sys

root = Path(__file__).resolve().parents[2]
wrapper = r'''
type observedHistoryConn struct {
    grpc.ClientConnInterface
    dir, caller string
}

func (c observedHistoryConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
    window, err := os.ReadFile(c.dir+"/window")
    if os.IsNotExist(err) { return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...) }
    if err != nil { panic(err) }
    var p peer.Peer
    err = c.ClientConnInterface.Invoke(ctx, method, args, reply, append(opts, grpc.Peer(&p))...)
    address := ""
    if p.Addr != nil { address = p.Addr.String() }
    row := map[string]string{"scenario":string(window), "caller":c.caller, "method":method, "peer":address, "code":status.Code(err).String(), "message":status.Convert(err).Message()}
    if string(window) == "history_time_write" {
        switch req := args.(type) {
        case *StartWorkflowExecutionRequest:
            row["workflow"] = req.GetStartRequest().GetWorkflowId()
        case *PollWorkflowExecutionTimeSkippingRequest:
            row["workflow"] = req.GetRequest().GetWorkflowExecution().GetWorkflowId()
        }
    }
    f, e := os.OpenFile(c.dir+"/calls.jsonl", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
    if e != nil { panic(e) }
    if e = json.NewEncoder(f).Encode(row); e != nil { panic(e) }
    if e = f.Close(); e != nil { panic(e) }
    return err
}
'''


def overlay(tmp):
    src = root / 'go/api/historyservice/v1/service_grpc.pb.go'
    text = src.read_text()
    constructor = 'return &historyServiceClient{cc}'
    assert text.count(constructor) == 1 and text.count('c.cc.Invoke(') == 78
    text = text.replace('import (', 'import (\n "os"\n "encoding/json"\n "google.golang.org/grpc/peer"', 1)
    text = text.replace(constructor, '''if dir := os.Getenv("HISTORY_PEERS"); dir != "" {
        cc = observedHistoryConn{cc, dir, os.Getenv("HISTORY_CALLER")}
    }
    ''' + constructor)
    dest = tmp / 'history-grpc.go'
    dest.write_text(text + wrapper)
    (tmp / 'history.json').write_text(json.dumps({'Replace': {str(src): str(dest)}}))


def report(results):
    api = (root / 'go/proto/internal/temporal/server/api/historyservice/v1/service.proto').read_text()
    methods = re.findall(r'^\s*rpc (\w+)\(', api, re.M)
    assert len(set(methods)) == 79
    sides = []
    for label, side in [('baseline', 'go'), ('rust_history', 'rust')]:
        run = json.loads((results / (label + '.json')).read_text())
        assert run['status'] == 'passed' and run['commit'] == os.environ['GITHUB_SHA']
        names = {s['name'] for s in run['scenarios'] if s['status'] == 'passed'}
        assert len(names) == 22
        folder = results / 'history-peers' / side
        seen = set()
        for raw in (folder / 'calls.jsonl').read_text().splitlines():
            r = json.loads(raw)
            m = r['method'].removeprefix('/temporal.server.api.historyservice.v1.HistoryService/')
            assert m in methods and r['scenario'] in names
            if not r['peer'] and r['code'] != 'OK':
                continue
            assert r['peer'] == '127.0.0.1:7234', r
            proof = json.loads((folder / r['scenario'] / 'history-baseline' / side / 'target.json').read_text())
            assert proof['commit'] == run['commit'] and proof['services']['history']['pid'] == run['services']['history']['pid']
            assert proof['services'][r['caller']]['impl'] == 'go'
            seen.add((m, r['scenario'], r['caller'], r['code'], r['message']))
        sides.append(seen)
    common = sides[0] & sides[1]
    ok = {row[0] for row in common if row[3] == 'OK'}
    lines = ['method\tpaired_success\tpaired_exact_error\tgo_only\trust_only']
    for m in methods:
        def rows(items):
            return json.dumps(sorted(r[1:] for r in items if r[0] == m))
        lines.append('\t'.join([m, rows(r for r in common if r[3] == 'OK'), rows(r for r in common if r[3] != 'OK'), rows(sides[0]-common), rows(sides[1]-common)]))
    (results / 'history-peers' / 'inventory.tsv').write_text('\n'.join(lines)+'\n')
    print('paired successes', len(ok), sorted(ok))
    print('paired exact errors', sorted(r for r in common if r[3] != 'OK'))
    assert {'StartWorkflowExecution', 'RecordWorkflowTaskStarted', 'RespondWorkflowTaskCompleted', 'RecordActivityTaskStarted', 'RespondActivityTaskCompleted', 'SignalWorkflowExecution'} <= ok


if sys.argv[1] == 'overlay':
    overlay(Path(sys.argv[2]))
else:
    report(Path(sys.argv[2]))
