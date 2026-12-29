"""Trace pinned Go clients using the actual peer of each History unary call."""
import json
import os
from pathlib import Path
import re
import sys

root = Path(__file__).resolve().parents[2]
workflow_id = r'''    if string(window) == "history_time_write" {
        switch req := args.(type) {
        case *StartWorkflowExecutionRequest:
            row["workflow"] = req.GetStartRequest().GetWorkflowId()
        case *PollWorkflowExecutionTimeSkippingRequest:
            row["workflow"] = req.GetRequest().GetWorkflowExecution().GetWorkflowId()
        }
    }
'''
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
    // HISTORY_WORKFLOW_ID
    f, e := os.OpenFile(c.dir+"/calls.jsonl", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
    if e != nil { panic(e) }
    if e = json.NewEncoder(f).Encode(row); e != nil { panic(e) }
    if e = f.Close(); e != nil { panic(e) }
    return err
}
'''


probe = os.environ.get('EVALS_SCENARIO') == 'scheduler_restart'
active = os.environ.get('EVALS_SCENARIO')
once = active in ('scheduler_once', 'scheduler_recurring', 'scheduler_unlimited', 'scheduler_catchup')
create = once or probe or os.environ.get('EVALS_SCENARIO') == 'scheduler_create' or active == 'scheduler_public_id_reuse'
scheduler = create or os.environ.get('EVALS_SCENARIO') == 'scheduler_public_trace'


def overlay(tmp):
    src = root / 'go/api/historyservice/v1/service_grpc.pb.go'
    constructor = 'return &historyServiceClient{cc}'
    if scheduler:
        src = root / 'go/chasm/lib/scheduler/gen/schedulerpb/v1/service_grpc.pb.go'
        constructor = 'return &schedulerServiceClient{cc}'
    text = src.read_text()
    assert text.count(constructor) == 1 and text.count('c.cc.Invoke(') == (9 if scheduler else 78)
    text = text.replace('import (', 'import (\n "os"\n "encoding/json"\n "google.golang.org/grpc/peer"', 1)
    text = text.replace(constructor, '''if dir := os.Getenv("HISTORY_PEERS"); dir != "" {
        cc = observedHistoryConn{cc, dir, os.Getenv("HISTORY_CALLER")}
    }
    ''' + constructor)
    dest = tmp / 'history-grpc.go'
    # SchedulerService has its own generated package and request types.
    trace = wrapper.replace('    // HISTORY_WORKFLOW_ID\n', '' if scheduler else workflow_id)
    if active == 'queue_executors':
        text = text.replace('import (', 'import (\n "fmt"\n "go.temporal.io/api/serviceerror"', 1)
        trace = trace.replace('map[string]string', 'map[string]any').replace('    var p peer.Peer', '''
    var finished chan error
    if _, ok := args.(*DescribeWorkflowExecutionRequest); ok {
        finished = make(chan error, 1)
        opts = append(opts, grpc.OnFinish(func(e error) { finished <- e }))
    }
    var p peer.Peer''').replace('    f, e :=', '''
    switch req := args.(type) {
    case *DeleteWorkflowExecutionRequest:
        row["ns"], row["workflow"], row["run"] = req.GetNamespaceId(), req.GetWorkflowExecution().GetWorkflowId(), req.GetWorkflowExecution().GetRunId()
    case *DescribeWorkflowExecutionRequest:
        x := req.GetRequest().GetExecution()
        row["ns"], row["namespace"], row["workflow"], row["run"] = req.GetNamespaceId(), req.GetRequest().GetNamespace(), x.GetWorkflowId(), x.GetRunId()
        if err != nil {
            var wire *status.Status
            select { case result := <-finished: wire = status.Convert(result); default: panic("missing Describe gRPC finish") }
            semantic := serviceerror.ToStatus(err)
            row["wire"], row["semantic"], row["type"] = wire.Proto(), semantic.Proto(), fmt.Sprintf("%T", err)
        }
    }
    f, e :=''')
    if active == "history_eager_peers":
        text = text.replace("import (", 'import (\n "go.temporal.io/api/serviceerror"\n tokenpb "go.temporal.io/server/api/token/v1"', 1)
        fields = Path(__file__).with_name("history-eager.go.inc").read_text()
        trace = trace.replace("map[string]string", "map[string]any").replace("    f, e :=", fields + "    f, e :=")
    if active == 'scheduler_public_id_reuse':
        trace = trace.replace('    f, e :=', '    if r, ok := args.(*DeleteScheduleRequest); ok { row["id"] = r.GetFrontendRequest().GetScheduleId() }\n    f, e :=')
    if create:
        text = text.replace('import (', 'import (\n "go.temporal.io/api/serviceerror"', 1)
        trace = trace.replace('status.Code(err)', 'serviceerror.ToStatus(err).Code()').replace(
            'status.Convert(err)', 'serviceerror.ToStatus(err)')
    dest.write_text(text + trace)
    replacements = {str(src): str(dest)}
    if active == "history_eager_peers":
        handler = root / "go/service/matching/handler.go"
        source = handler.read_text()
        anchor = "return h.engine.GrantEagerDispatch(ctx, request)"
        assert source.count(anchor) == 1
        source = source.replace("import (", 'import (\n "strings"\n "go.temporal.io/api/serviceerror"', 1)
        hook = Path(__file__).with_name("history-eager-matching.go.inc").read_text()
        patched = tmp / "eager-matching.go"
        patched.write_text(source.replace(anchor, hook + anchor))
        replacements[str(handler)] = str(patched)
    if active == 'scheduler_catchup':
        frontend = root / 'go/service/frontend/workflow_handler.go'
        handler = frontend.read_text()
        anchor = 'return wh.convertToStartWorkflowExecutionResponse(resp, namespaceName)'
        assert handler.count(anchor) == 1
        handler = handler.replace('import (', 'import (\n "os"', 1).replace(anchor, r'''
        if dir := os.Getenv("HISTORY_PEERS"); dir != "" && strings.HasPrefix(request.GetRequestId(), "sched-auto-") && strings.HasPrefix(request.GetWorkflowId(), "once-") {
            // History has committed the workflow. Withhold only the first response.
            row := fmt.Sprintf("%s %s %s\n", request.GetRequestId(), request.GetWorkflowId(), resp.GetRunId())
            marker, err := os.OpenFile(dir+"/lost-start", os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
            if err == nil {
                if _, err := marker.WriteString(row); err != nil { panic(err) }
                if err := marker.Close(); err != nil { panic(err) }
                return nil, serviceerror.NewUnavailable("eval lost scheduler start reply")
            }
            if !os.IsExist(err) { panic(err) }
            logFile, err := os.OpenFile(dir+"/returned-starts", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
            if err != nil { panic(err) }
            if _, err := logFile.WriteString(row); err != nil { panic(err) }
            if err := logFile.Close(); err != nil { panic(err) }
        }
        ''' + anchor)
        patched = tmp / 'scheduler-frontend.go'
        patched.write_text(handler)
        replacements[str(frontend)] = str(patched)
    if active == 'scheduler_unlimited':
        # Observe actual TCP dials separately from cached gRPC failures. Never
        # reset backoff, connect, or use WaitForReady in the observation path.
        for path, anchor, event in [
            ('common/rpc/grpc.go', 'dtrace.endNetworkDial(ndt, dialErr)',
             'if s == "127.0.0.1:7234" { fmt.Fprintf(os.Stderr, "peer-timing %d dial %v\\n", time.Now().UnixNano(), dialErr) }'),
            ('client/history/connections.go', 'if now.Before(deadline) {\n\t\t\tcontinue\n\t\t}\n\t\tif v, ok := c.conns.LoadAndDelete(addr); ok {',
             'fmt.Fprintf(os.Stderr, "peer-timing %d evict %s\\n", time.Now().UnixNano(), addr)'),
        ]:
            source = root / 'go' / path
            code = source.read_text()
            assert code.count(anchor) == 1
            imports = 'import (\n "os"' + ('\n "fmt"' if path.endswith('grpc.go') else '')
            code = code.replace('import (', imports, 1).replace(anchor, anchor + '\n' + event)
            patched = tmp / source.name
            patched.write_text(code)
            replacements[str(source)] = str(patched)
        text = text.replace('import (', 'import (\n "fmt"\n "time"', 1)
        trace = trace.replace('    var p peer.Peer', '''    if conn, ok := c.ClientConnInterface.(*grpc.ClientConn); ok {
        fmt.Fprintf(os.Stderr, "peer-timing %d invoke %p %s %s\\n", time.Now().UnixNano(), conn, conn.GetState(), method)
    }
    var p peer.Peer''')
        dest.write_text(text + trace)
    (tmp / 'history.json').write_text(json.dumps({'Replace': replacements}))


def report(results):
    api = (root / 'go/proto/internal/temporal/server/api/historyservice/v1/service.proto').read_text()
    methods = re.findall(r'^\s*rpc (\w+)\(', api, re.M)
    assert len(set(methods)) == 79
    sides = []
    for label, side in [('baseline', 'go'), ('rust_history', 'rust')]:
        run = json.loads((results / (label + '.json')).read_text())
        assert run['status'] == 'passed' and run['commit'] == os.environ['GITHUB_SHA']
        names = {s['name'] for s in run['scenarios'] if s['status'] == 'passed'}
        if active == 'scheduler_public_id_reuse':
            assert names == {active}
            folder = results / 'history-peers' / side
            proof = json.loads((folder / active / 'history-baseline' / side / 'target.json').read_text())
            assert proof['commit'] == run['commit'] and proof['listener']['address'] == '127.0.0.1:7234'
            for service in ('frontend', 'history', 'matching', 'worker'):
                assert proof['services'][service]['pid'] == run['services'][service]['pid']
                assert proof['services'][service]['impl'] == (side if service == 'history' else 'go')
            calls = [json.loads(line) for line in (folder / 'calls.jsonl').read_text().splitlines()]
            assert len(calls) == 6
            for index, order in enumerate(('before', 'after', 'race')):
                record = json.loads((folder / (order + '.json')).read_text())
                pair = calls[2*index:2*index+2]
                assert all(c['caller'] == 'frontend' and c['peer'] == '127.0.0.1:7234'
                           and c['method'].endswith('/DeleteSchedule') and c['scenario'] == active
                           and c['id'] == record['id'] for c in pair), pair
                assert record['replay'] in ('OK', 'NotFound')
                deleted = record['replay'] == 'OK'
                assert [c['code'] for c in pair] == ['OK', 'OK' if deleted else 'FailedPrecondition']
                assert pair[1]['message'] == ('' if deleted else 'schedule closed')
                snapshot = folder / f"{record['id']}-{str(deleted).lower()}.tsv"
                assert len(snapshot.read_text().splitlines()) == 2
                print(side, order, 'public', record['replay'], 'History', pair[1]['code'], 'replacement closed', deleted)
            continue
        if probe:
            folder = results / 'history-peers' / side
            windows = ['scheduler_create'] + [f'scheduler_probe_{phase}_{n}' for n in range(3) for phase in ('immediate', 'settled')]
            assert names == set(windows)
            pids = set()
            calls = [json.loads(line) for line in (folder / 'calls.jsonl').read_text().splitlines()]
            for name in windows:
                proof = json.loads((folder / name / 'history-baseline' / side / 'target.json').read_text())
                assert proof['commit'] == run['commit']
                for service, entry in proof['services'].items():
                    if service != 'history' or name == 'scheduler_create':
                        assert entry['pid'] == run['services'][service]['pid']
                pids.add(proof['services']['history']['pid'])
                if name == 'scheduler_create':
                    continue
                rows = [r for r in calls if r['scenario'] == name]
                assert rows
                for r in rows:
                    assert r['caller'] == 'frontend' and r['method'] == '/temporal.server.chasm.lib.scheduler.proto.v1.SchedulerService/CreateSchedule'
                    if r['peer']:
                        assert r['peer'] == '127.0.0.1:7234' and r['code'] == 'OK'
                    else:
                        assert r['code'] == 'Unavailable' and '127.0.0.1:7234: connect: connection refused' in r['message']
                print(side, name, 'FIRST', rows[0]['code'], 'all attempts', [r['code'] for r in rows])
                assert len(rows) == 1 and rows[0]['code'] == 'OK', rows
            assert len(pids) == 7
            continue
        if once:
            assert names == {active, active + '_replay'}
        elif scheduler:
            assert names == ({'scheduler_create', 'scheduler_replay'} if create else {'scheduler_public_trace'})
        else:
            assert len(names) == 22
        folder = results / 'history-peers' / side
        if active == 'scheduler_catchup':
            lost = (folder / 'lost-start').read_text().split()
            returned = [line.split() for line in (folder / 'returned-starts').read_text().splitlines()]
            print(side, 'lost start', lost, 'returned starts', returned)
            assert len(lost) == 3 and returned[0] == lost and len(returned) == 3
            assert all(len({row[i] for row in returned}) == 3 for i in range(3))
        seen = set()
        patches = 0
        if create:
            proofs = [json.loads((folder / name / 'history-baseline' / side / 'target.json').read_text())
                      for name in ((active, active + '_replay') if once else ('scheduler_create', 'scheduler_replay'))]
            for service, entry in proofs[0]['services'].items():
                assert entry['pid'] == run['services'][service]['pid']
                assert (entry['pid'] != proofs[1]['services'][service]['pid']) == (service == 'history')
            outcomes = {name: [] for name in names}
        for raw in (folder / 'calls.jsonl').read_text().splitlines():
            r = json.loads(raw)
            m = r['method'].removeprefix('/temporal.server.api.historyservice.v1.HistoryService/')
            if create:
                prefix = '/temporal.server.chasm.lib.scheduler.proto.v1.SchedulerService/'
                assert r['method'].startswith(prefix) and r['caller'] == 'frontend', r
                if not r['peer']:
                    assert not once
                    assert r['scenario'] == 'scheduler_replay' and not outcomes['scheduler_replay'], r
                    assert r['method'] == prefix + 'CreateSchedule' and r['code'] == 'Unavailable', r
                    assert '127.0.0.1:7234: connect: connection refused' in r['message'], r
                    print(side, 'pre-connection refusal', r)
                    continue
                assert r['peer'] == '127.0.0.1:7234', r
                outcomes[r['scenario']].append((r['method'][len(prefix):], r['code']))
                if r['code'] == 'AlreadyExists':
                    assert re.fullmatch(r'schedule "eval-paused-[a-f0-9-]{36}" is already registered', r['message']), r
                else:
                    assert not r['message'], r
                continue
            if scheduler:
                assert r['method'] == '/temporal.server.chasm.lib.scheduler.proto.v1.SchedulerService/PatchSchedule', r
                assert r['caller'] == 'frontend' and r['code'] == 'OK' and not r['message'], r
                patches += 1
            else:
                assert m in methods
            assert r['scenario'] in names
            if not r['peer'] and r['code'] != 'OK':
                continue
            assert r['peer'] == '127.0.0.1:7234', r
            proof = json.loads((folder / r['scenario'] / 'history-baseline' / side / 'target.json').read_text())
            assert proof['commit'] == run['commit'] and proof['services']['history']['pid'] == run['services']['history']['pid']
            assert proof['services'][r['caller']]['impl'] == 'go'
            seen.add((m, r['scenario'], r['caller'], r['code'], r['message']))
        if create:
            for name, calls in outcomes.items():
                print(side, name, calls)
                if once:
                    expected = [('CreateSchedule', 'OK'), ('DescribeSchedule', 'OK')]
                    if name in ('scheduler_unlimited_replay', 'scheduler_catchup_replay'):
                        expected.append(('DeleteSchedule', 'OK'))
                    assert calls == expected
                    continue
                assert calls == [('CreateSchedule', 'OK'), ('CreateSchedule', 'OK'),
                                 ('CreateSchedule', 'AlreadyExists'), ('DescribeSchedule', 'OK')]
            sides.append(outcomes)
            continue
        if scheduler:
            # Five triggers twice, five replays, two extras, then all seven again.
            assert patches == 24, (side, patches)
            print(side, patches, 'successful public patches from Go Frontend to History')
        sides.append(seen)
    if probe or active == "scheduler_public_id_reuse":
        return
    if scheduler:
        assert sides[0] == sides[1]
        return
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
