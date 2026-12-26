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
	var identity string
	var remote peer.Peer
	if string(window) == "matching_arrivals" {
		switch req := args.(type) {
		case *AddWorkflowTaskRequest:
			if c.caller == "history" && strings.HasPrefix(req.GetExecution().GetWorkflowId(), "arrival-") {
				identity = fmt.Sprintf("%s\t%s\t%d", req.Execution.WorkflowId, req.Execution.RunId, req.ScheduledEventId)
			}
		case interface{ GetPollerId() string }:
			if c.caller == "evals" {
				identity = req.GetPollerId()+"\t-\t0"
			}
		}
	}
	var start int64
	if identity != "" {
		opts = append(opts, grpc.Peer(&remote))
		start = time.Now().UnixNano()
	}
	err = c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	if identity != "" {
		finish := time.Now().UnixNano()
		attempts, openErr := os.OpenFile(c.dir+"/attempts.tsv", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
		if openErr != nil { panic(openErr) }
		if _, writeErr := fmt.Fprintf(attempts, "%d\t%d\t%s\t%s\t%v\t%s\n", start, finish, identity, method, remote.Addr, status.Code(err)); writeErr != nil { panic(writeErr) }
		if closeErr := attempts.Close(); closeErr != nil { panic(closeErr) }
	}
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
    text = text.replace('import (', 'import (\n\t"os"\n\t"fmt"\n\t"strings"\n\t"time"\n\t"google.golang.org/grpc/peer"', 1).replace(constructor, '''if dir := os.Getenv("MATCHING_TRACE_DIR"); dir != "" {
		cc = tracedMatchingConn{cc, dir, os.Getenv("MATCHING_TRACE_CALLER")}
	}
	''' + constructor)
    copy = tmp / source.name
    copy.write_text(text + WRAPPER)
    (tmp / 'matching.json').write_text(json.dumps({'Replace': {str(source): str(copy)}}))


def arrivals(directory):
    phases, stored, delivered = {}, collections.defaultdict(set), collections.Counter()
    for line in (directory / 'arrivals.tsv').read_text().splitlines():
        timestamp, key, run, state, *fields = line.split('\t')
        if key == 'phase':
            phases[state] = int(timestamp)
        elif state == 'stored':
            stored[key, run].add(tuple(fields))
        else:
            assert state == 'delivered'
            delivered[key, run] += 1
    assert phases['signal'] < phases['draining'] < phases['closed'] < phases['exited']
    assert len(stored) == 72 and set(stored) == set(delivered) and set(delivered.values()) == {1}
    adds, polls = collections.defaultdict(list), collections.defaultdict(list)
    for line in (directory / 'attempts.tsv').read_text().splitlines():
        start, end, key, run, event, method, address, code = line.split('\t')
        attempt = (int(start), int(end), address, code)
        if method.endswith('/AddWorkflowTask'):
            assert (key, run) in stored and len(stored[key, run]) == 1
            assert event == next(iter(stored[key, run]))[0]
            adds[key, run].append(attempt)
        elif method.startswith(PREFIX + 'Poll'):
            polls[method, key].append(attempt)
    assert set(adds) == set(stored) and len(polls) == 6
    counts = collections.Counter()
    for (key, run), attempts in adds.items():
        phase = key.split('-')[1]
        counts[phase] += 1
        first = min(attempts)[0]
        assert sum(item[3] == 'OK' for item in attempts) == 1, (key, attempts)
        if phase == 'before':
            assert first < phases['signal']
        elif phase == 'during':
            assert phases['draining'] <= first < phases['closed']
        elif phase == 'closed':
            assert phases['closed'] <= first < phases['exited']
        else:
            assert first >= phases['exited']
    assert counts == {'before': 48, 'during': 8, 'closed': 8, 'after': 8}
    for key, attempts in polls.items():
        first, *middle, retry = sorted(attempts)
        assert first[2:] == ('127.0.0.1:7335', 'OK') and first[1] >= phases['signal'], (key, attempts)
        assert retry[2:] == ('127.0.0.1:7235', 'OK') and retry[0] >= phases['exited']
        if middle:
            assert phases['draining'] <= first[0] < phases['closed']
            late, stale = middle
            assert phases['closed'] <= late[0] <= late[1] < phases['exited'] <= stale[0], (key, attempts)
            assert late[3] == stale[3] == 'Unavailable'
        else:
            assert first[0] < phases['signal']
    print(directory.name, 'acknowledged and delivered', counts, 'Add retries', sum(map(len, adds.values())) - len(adds),
          'destinations', collections.Counter((key.split('-')[1], item[2], item[3]) for (key, run), attempts in adds.items() for item in attempts))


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
    hosts = focus in ('matching_hosts', 'matching_eviction', 'matching_arrivals')
    traces = []
    windows = []
    for label in ['baseline', 'rust_matching'] + (['go_rust', 'rust_go'] if hosts else []):
        run = json.loads((results / (label + '.json')).read_text())
        assert run['status'] == 'passed' and run['commit'] == os.environ['GITHUB_SHA']
        assert len({s['pid'] for s in run['services'].values()}) == 4
        names = {s['name'] for s in run['scenarios'] if s['status'] == 'passed'}
        if polls or restart or dispatch or force or hosts or focus == 'matching_replication':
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
        traces.append(calls)
        if focus == 'matching_arrivals':
            arrivals(output / label)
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
            if focus == 'matching_arrivals':
                for method in ('PollWorkflowTaskQueue', 'PollActivityTaskQueue', 'PollNexusTaskQueue'):
                    assert calls[method][focus, 'evals', 'OK'] == 4, method
                    assert calls[method][focus, 'evals', 'Unavailable'] == 2, method
                assert calls['CancelOutstandingPoll'][focus, 'evals', 'OK'] == 6
        return
    if force:
        for calls in traces:
            for method, status, count in [('ForceLoadTaskQueuePartition', 'OK', 12),
                                          ('ForceUnloadTaskQueuePartition', 'OK', 16),
                                          ('DescribeTaskQueuePartition', 'OK', 12),
                                          ('DescribeTaskQueuePartition', 'FailedPrecondition', 16)]:
                assert calls[method]['matching_force', 'evals', status] == count * int(os.environ['ITERATIONS']), method
        return
    for task, window in [('Workflow', 'workflow_complete'), ('Activity', 'transfer_dispatch')]:
        for method, role in [(f'Add{task}Task', 'history'), (f'Poll{task}TaskQueue', 'frontend')]:
            assert (window, role, 'OK') in go[method].keys() & rust[method].keys(), method


if __name__ == '__main__':
    {'overlay': overlay, 'report': report}[sys.argv[1]](Path(sys.argv[2]))
