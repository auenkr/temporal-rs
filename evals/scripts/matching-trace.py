"""Actions-only Matching client overlay and paired status coverage report."""
import collections
import json
import os
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[2]
API = 'temporal/server/api/matchingservice/v1/service.proto'
PREFIX = '/temporal.server.api.matchingservice.v1.MatchingService/'

WRAPPER = r'''
type tracedMatchingConn struct {
	grpc.ClientConnInterface
	dir, caller string
}

func (c tracedMatchingConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	window, err := os.ReadFile(c.dir + "/window")
	if os.IsNotExist(err) {
		return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	}
	if err != nil {
		panic(err)
	}
	err = c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	out, openErr := os.OpenFile(c.dir+"/calls.tsv", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if openErr != nil {
		panic(openErr)
	}
	if _, writeErr := out.WriteString(string(window)+"\t"+c.caller+"\t"+method+"\t"+status.Code(err).String()+"\n"); writeErr != nil {
		panic(writeErr)
	}
	if closeErr := out.Close(); closeErr != nil {
		panic(closeErr)
	}
	return err
}
'''


def overlay(tmp):
    source = ROOT / 'go/api/matchingservice/v1/service_grpc.pb.go'
    text = source.read_text()
    constructor = 'return &matchingServiceClient{cc}'
    assert text.count(constructor) == 1 and text.count('c.cc.Invoke(') == 44
    text = text.replace('import (', 'import (\n\t"os"', 1).replace(constructor, '''if dir := os.Getenv("MATCHING_TRACE_DIR"); dir != "" {
		cc = tracedMatchingConn{cc, dir, os.Getenv("MATCHING_TRACE_CALLER")}
	}
	''' + constructor)
    copy = tmp / source.name
    text += WRAPPER
    if os.environ.get('EVALS_SCENARIO') in {'matching_heartbeat', 'all'}:
        invoke = 'err = c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)'
        assert text.count(invoke) == 1
        text = text.replace(invoke, r'''
    phase := string(window)+"-initial"
    var finished chan string
    if heartbeat, ok := args.(*RecordWorkerHeartbeatRequest); ok {
        if marker, e := os.ReadFile(c.dir+"/heartbeat-phase"); e == nil { phase = string(window)+"-"+string(marker) }
        items := heartbeat.GetHeartbeartRequest().GetWorkerHeartbeat()
        if len(items) == 1 && items[0].GetWorkerIdentity() == "heartbeat-control" {
            phase = items[0].GetTaskQueue()
        }
        finished = make(chan string, 1)
        opts = append(opts, grpc.OnFinish(func(e error) { select { case finished <- status.Code(e).String(): default: } }))
    }
    err = c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
    if finished != nil {
        wire := "NoFinish"
        select {
        case wire = <-finished:
        default:
        }
        if key := ctx.Value(hbOrdinal{}); key != nil {
            log, e := os.OpenFile(c.dir+"/heartbeat-attempts.tsv", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
            if e != nil { panic(e) }
            if _, e := fmt.Fprintf(log, "%v\t%s\t%s\t%s\n", key, phase, status.Code(err), wire); e != nil { panic(e) }
            if e := log.Close(); e != nil { panic(e) }
        }
        f, openErr := os.OpenFile(c.dir+"/heartbeat-wire.tsv", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
        if openErr != nil { panic(openErr) }
        if _, writeErr := f.WriteString(phase+"\t"+c.caller+"\t"+status.Code(err).String()+"\t"+wire+"\n"); writeErr != nil { panic(writeErr) }
        if closeErr := f.Close(); closeErr != nil { panic(closeErr) }
    }''')
    if os.environ.get('EVALS_SCENARIO') == 'matching_hosts':
        from matching_routes import instrument
        text = instrument(text)
    replacements = {str(source): str(copy)}
    if os.environ.get('EVALS_SCENARIO') in {'matching_heartbeat', 'all'}:
        front = ROOT / 'go/service/frontend/workflow_handler.go'
        sig = ') (*workflowservice.RecordWorkerHeartbeatResponse, error) {'
        original = front.read_text()
        assert original.count(sig) == 1
        target = tmp / front.name
        target.write_text(original.replace(sig, r''') (_ *workflowservice.RecordWorkerHeartbeatResponse, resultErr error) {
    ctx = matchingservice.BeginHeartbeat(ctx)
    defer func() { matchingservice.EndHeartbeat(ctx, resultErr) }()'''))
        replacements[str(front)] = str(target)
        text = text.replace('import (', 'import (\n    "fmt"\n    "sync/atomic"', 1)
        text += r'''
type hbOrdinal struct{}
var hbSequence atomic.Uint64
func BeginHeartbeat(ctx context.Context) context.Context {
    return context.WithValue(ctx, hbOrdinal{}, fmt.Sprintf("%d-%d", os.Getpid(), hbSequence.Add(1)))
}
func EndHeartbeat(ctx context.Context, err error) {
    dir := os.Getenv("MATCHING_TRACE_DIR")
    if dir == "" { return }
    f, e := os.OpenFile(dir+"/heartbeat-handler.tsv", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
    if e != nil { panic(e) }
    if _, e := fmt.Fprintf(f, "%v\t%T\n", ctx.Value(hbOrdinal{}), err); e != nil { panic(e) }
    if e := f.Close(); e != nil { panic(e) }
}
'''
    copy.write_text(text)
    (tmp / 'matching.json').write_text(json.dumps({'Replace': replacements}))


def report(results):
    focus = os.environ.get('EVALS_SCENARIO')
    dispatch = focus in {'matching_dispatch', 'matching_stream', 'matching_recovery'}
    restart = focus == 'matching_poll_restart'
    polls = focus == 'matching_polls'
    proto = (ROOT / 'go/proto/internal' / API).read_text()
    methods = set(re.findall(r'^\s*rpc (\w+)\(', proto, re.M))
    assert len(methods) == 44
    output = results / 'trace'
    force = os.environ.get('EVALS_SCENARIO') == 'matching_force'
    hosts = focus in ('matching_hosts', 'matching_eviction')
    traces = []
    windows = []
    for label in ['baseline', 'rust_matching'] + (['go_rust', 'rust_go'] if hosts else []):
        run = json.loads((results / (label + '.json')).read_text())
        assert run['status'] == 'passed' and run['commit'] == os.environ['GITHUB_SHA']
        assert len({s['pid'] for s in run['services'].values()}) == 4
        names = {s['name'] for s in run['scenarios'] if s['status'] == 'passed'}
        if polls or restart or dispatch or force or hosts or focus in {'matching_replication', 'matching_heartbeat'}:
            assert names == {os.environ['EVALS_SCENARIO']} and len(run['scenarios']) == 1
        else:
            assert len(names) == len(run['scenarios']) == 22
        windows.append(names)
        calls = collections.defaultdict(collections.Counter)
        for line in (output / label / 'calls.tsv').read_text().splitlines():
            scenario, caller, path, code = line.split('\t')
            method = path.removeprefix(PREFIX)
            assert path.startswith(PREFIX) and method in methods and scenario in names
            assert caller in {'evals', 'history', 'frontend', 'worker'} and code.isalpha()
            calls[method][scenario, caller, code] += 1
        if focus == 'matching_hosts':
            from matching_routes import report as route_report
            route_report(output / label)
        traces.append(calls)
    assert windows[0] == windows[1]
    go, rust = traces[:2]
    observed = set(go) | set(rust)
    compared = {m for m in observed if go[m].keys() & rust[m].keys()}
    exact = {m for m in compared if go[m].keys() == rust[m].keys()}
    lines = ['## Matching client status coverage', os.environ['GITHUB_SHA'],
             f'{len(observed)}/44 observed, {len(compared)} with a shared window/caller/status, '
             f'{len(exact)} identical sets, {len(methods - observed)} untested.',
             'Windows mark call start and include background work. Counts include retries. '
             'Client statuses do not establish response equality or server receipt.', '',
             '| RPC | Go calls | Rust calls | Status sets |', '|---|---:|---:|---|']
    with (output / 'comparison.tsv').open('w') as f:
        print('rpc\twindow\tcaller\tstatus\tgo\trust', file=f)
        for m in sorted(methods):
            a, b = go[m], rust[m]
            kind = ('untested' if m not in observed else 'equal' if m in exact else
                    'partial' if m in compared else 'unpaired')
            lines.append(f'| {m} | {sum(a.values())} | {sum(b.values())} | {kind} |')
            for key in sorted(a.keys() | b.keys()):
                print(m, *key, a[key], b[key], sep='\t', file=f)
    summary = '\n'.join(lines) + '\n'
    (output / 'summary.md').write_text(summary)
    print(summary)
    with open(os.environ['GITHUB_STEP_SUMMARY'], 'a') as f:
        f.write(summary)
    if windows[0] == {'matching_replication'}:
        for method in ('UpdateWorkerBuildIdCompatibility GetWorkerBuildIdCompatibility GetTaskQueueUserData '
                       'UpdateWorkerVersioningRules GetWorkerVersioningRules SyncDeploymentUserData '
                       'ApplyTaskQueueUserDataReplicationEvent GetBuildIdTaskQueueMapping UpdateTaskQueueUserData '
                       'ReplicateTaskQueueUserData CheckTaskQueueUserDataPropagation CheckTaskQueueVersionMembership').split():
            assert ('matching_replication', 'evals', 'OK') in go[method].keys() & rust[method].keys(), method
        for method, code in [('UpdateTaskQueueUserData', 'InvalidArgument'), ('UpdateWorkerVersioningRules', 'FailedPrecondition')]:
            assert ('matching_replication', 'evals', code) in go[method].keys() & rust[method].keys(), method
        return
    if focus == 'all':
        for label in ('baseline', 'rust_matching'):
            for suffix in ('wire', 'sdk'):
                print(label, suffix, collections.Counter((output / label / f'heartbeat-{suffix}.tsv').read_text().splitlines()))
    if focus == 'matching_heartbeat':
        n = int(os.environ['ITERATIONS'])
        for label in ('baseline', 'rust_matching'):
            wire = collections.Counter(tuple(line.split('\t')) for line in (output / label / 'heartbeat-wire.tsv').read_text().splitlines())
            public = collections.Counter((output / label / 'heartbeat-public.tsv').read_text().splitlines())
            print(label, wire, public)
            for phase, caller, code, count in [('steady-direct', 'evals', 'OK', 2), ('steady-public', 'frontend', 'OK', 2),
                                               ('pre-cancel', 'evals', 'Canceled', 2), ('queued-cancel', 'evals', 'Canceled', 2),
                                               ('drain', 'evals', 'OK', 1), ('term-offline', 'evals', 'Unavailable', 1),
                                               ('kill-offline', 'evals', 'Unavailable', 1), ('term-recovered', 'frontend', 'OK', 1),
                                               ('kill-recovered', 'frontend', 'OK', 1)]:
                assert wire[phase, caller, code, code] == n * count, (label, phase, wire)
            assert not any(key[0] == 'pre-cancel' and key[1] == 'frontend' for key in wire)
        return
    if restart:
        iterations = int(os.environ['ITERATIONS'])
        for method in ['PollWorkflowTaskQueue', 'PollActivityTaskQueue', 'PollNexusTaskQueue']:
            for calls in traces:
                direct = {code: count for (window, role, code), count in calls[method].items()
                          if window == 'matching_poll_restart' and role == 'evals'}
                assert direct == {'OK': 2 * iterations, 'Unavailable': iterations}, (method, direct)
        return
    if polls:
        iterations = int(os.environ['ITERATIONS'])
        for method, counts in {
            'CancelOutstandingWorkerPollsPartition': {'OK': 6},
            'DrainSessionWorkerQueue': {'OK': 2, 'InvalidArgument': 1},
            'GrantEagerDispatch': {'OK': 1, 'InvalidArgument': 3},
            'CancelOutstandingPoll': {'OK': 4},
            'PollWorkflowTaskQueue': {'OK': 8, 'Canceled': 1, 'InvalidArgument': 1},
            'PollActivityTaskQueue': {'OK': 8, 'Canceled': 1, 'InvalidArgument': 1},
        }.items():
            for calls in traces:
                direct = {code: count for (window, role, code), count in calls[method].items()
                          if window == 'matching_polls' and role == 'evals'}
                assert direct == {code: n * iterations for code, n in counts.items()}, (method, direct)
        return
    if dispatch:
        required = [('UpdateTaskQueueConfig', 'frontend'), ('AddActivityTask', 'history'),
                    ('PollActivityTaskQueue', 'frontend')]
        if focus == 'matching_dispatch':
            required.append(('UpdateFairnessState', 'evals'))
        for method, caller in required:
            assert (focus, caller, 'OK') in go[method].keys() & rust[method].keys(), method
        return
    if hosts:
        for calls in traces:
            for method, role, code in [('ListTaskQueuePartitions', 'evals', 'OK'),
                                       ('DescribeTaskQueuePartition', 'evals', 'OK'),
                                       ('DescribeTaskQueuePartition', 'evals', 'FailedPrecondition'),
                                       ('DescribeTaskQueuePartition', 'frontend', 'OK'),
                                       ('AddWorkflowTask', 'history', 'OK'),
                                       ('PollWorkflowTaskQueue', 'frontend', 'OK')]:
                assert calls[method][focus, role, code] > 0, method
            if focus == 'matching_eviction':
                for method in ('PollWorkflowTaskQueue', 'PollActivityTaskQueue', 'PollNexusTaskQueue'):
                    assert calls[method][focus, 'evals', 'OK'] == 2, method
                assert calls['CancelOutstandingPoll'][focus, 'evals', 'OK'] == 3
        return
    if force:
        for calls in traces:
            for method, status, count in [('ForceLoadTaskQueuePartition', 'OK', 16),
                                          ('ForceUnloadTaskQueue', 'OK', 8),
                                          ('ForceUnloadTaskQueuePartition', 'OK', 16),
                                          ('DescribeTaskQueuePartition', 'OK', 16),
                                          ('DescribeTaskQueuePartition', 'FailedPrecondition', 24)]:
                assert calls[method]['matching_force', 'evals', status] == count * int(os.environ['ITERATIONS']), method
        return
    for task, window in [('Workflow', 'workflow_complete'), ('Activity', 'transfer_dispatch')]:
        for method, role in [(f'Add{task}Task', 'history'), (f'Poll{task}TaskQueue', 'frontend')]:
            assert (window, role, 'OK') in go[method].keys() & rust[method].keys(), method


if __name__ == '__main__':
    {'overlay': overlay, 'report': report}[sys.argv[1]](Path(sys.argv[2]))
