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


QUERY_HELPER = r'''
func QueryMarker() string {
	dir := os.Getenv("MATCHING_TRACE_DIR")
	if dir == "" {
		return ""
	}
	key, err := os.ReadFile(dir + "/query-window")
	if os.IsNotExist(err) {
		return ""
	}
	if err != nil {
		panic(err)
	}
	return string(key)
}

func QueryEvent(key, event string) {
	if key == "" {
		return
	}
	f, err := os.OpenFile(os.Getenv("MATCHING_TRACE_DIR")+"/queries.tsv", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		panic(err)
	}
	if _, err := f.WriteString(key+"\t"+event+"\n"); err != nil {
		panic(err)
	}
	if err := f.Close(); err != nil {
		panic(err)
	}
}
'''


def query_overlay(tmp, replacements, wrapper):
    frontend = ROOT / 'go/service/frontend/workflow_handler.go'
    history = ROOT / 'go/service/history/api/queryworkflow/api.go'
    for source, anchors in [(frontend, [('if wh.config.DisallowQuery(request.GetNamespace()) {', 'frontend')]),
                            (history, [('scope := shardContext.GetMetricsHandler().WithTags(metrics.OperationTag(metrics.HistoryQueryWorkflowScope))', 'history'),
                                       ('defer queryReg.RemoveQuery(queryID)', 'buffered'),
                                       ('case enumspb.QUERY_RESULT_TYPE_ANSWERED:', 'answered'),
                                       ('case workflow.QueryCompletionTypeUnblocked:', 'unblocked'),
                                       ('if safeToDispatchDirectly {', 'direct')])]:
        text = source.read_text()
        for anchor, event in anchors:
            assert text.count(anchor) == 1, anchor
            hook = f'matchingservice.QueryEvent(queryMarker, "{event}")'
            if event in ('frontend', 'history'):
                insertion = 'queryMarker := matchingservice.QueryMarker()\n\t' + hook + '\n\t' + anchor
            else:
                insertion = anchor + '\n\t' + hook
            text = text.replace(anchor, insertion)
        copy = tmp / source.name
        copy.write_text(text)
        replacements[str(source)] = str(copy)
    # Gate the second workflow task before acquiring a workflow lease. The
    # dedicated queue runs alone while the gate exists. Never gate task 2
    # (the first scheduled event), and bound the delay even on harness failure.
    source = ROOT / 'go/service/history/api/recordworkflowtaskstarted/api.go'
    anchor = 'scheduledEventID := req.GetScheduledEventId()'
    text = source.read_text()
    assert text.count(anchor) == 1
    text = text.replace('import (', 'import (\n\t"os"\n\t"time"', 1).replace(anchor, anchor + r'''
	if dir := os.Getenv("MATCHING_TRACE_DIR"); dir != "" && scheduledEventID > 2 {
		if key, err := os.ReadFile(dir+"/hold-next"); err == nil {
			if err := os.WriteFile(dir+"/held-"+string(key), []byte("held"), 0600); err != nil {
				return nil, err
			}
			deadline := time.Now().Add(3*time.Second)
			for time.Now().Before(deadline) {
				if _, err := os.Stat(dir+"/release-"+string(key)); err == nil {
					break
				}
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(5*time.Millisecond):
				}
			}
		}
	}
''')
    copy = tmp / 'record-start.go'
    copy.write_text(text)
    replacements[str(source)] = str(copy)
    invoke = 'err = c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)'
    return wrapper.replace(invoke, '''key := ""
	if method == MatchingService_QueryWorkflow_FullMethodName || method == MatchingService_RespondQueryTaskCompleted_FullMethodName {
		key = QueryMarker()
	}
	''' + invoke + '''
	if key != "" {
		QueryEvent(key, method+"/"+status.Code(err).String())
	}''') + QUERY_HELPER


def check_queries(output, traces):
    for label, calls in zip(['baseline', 'rust_matching'], traces):
        directory = output / label
        events = collections.defaultdict(collections.Counter)
        for line in (directory / 'queries.tsv').read_text().splitlines():
            key, event = line.split('\t')
            events[key][event.removeprefix(PREFIX)] += 1
        states = {p.name[4:]: p.read_text() for p in directory.glob('sdk-*')}
        assert events.keys() == states.keys(), (events, states)
        for key, counts in sorted(events.items()):
            print(label, key, states[key], dict(counts))
        for i in range(1, int(os.environ['ITERATIONS']) + 1):
            natural = [key for key in states if key.startswith(f'{i}-natural-')]
            assert natural and states[f'{i}-natural-{len(natural)}'] == 'waiting'
            assert states[f'{i}-buffered'] == 'starting' and events[f'{i}-buffered']['answered'] == 1
            assert states[f'{i}-gated'] == 'waiting' and events[f'{i}-gated']['answered'] == 1
            assert states[f'{i}-direct'] == 'waiting' and events[f'{i}-direct']['direct'] == 1
        for key, c in events.items():
            assert states[key] in ('starting', 'waiting') and c['frontend'] == c['history'] == 1, key
            assert c['buffered'] == c['answered'] + c['unblocked'] and c['buffered'] + c['direct'] == 1, key
            assert c['QueryWorkflow/OK'] == c['RespondQueryTaskCompleted/OK'] == c['direct'] + c['unblocked'], key
        for method in ('QueryWorkflow', 'RespondQueryTaskCompleted'):
            assert sum(c[method + '/OK'] for c in events.values()) == sum(calls[method].values())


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
    replacements = {str(source): str(copy)}
    wrapper = WRAPPER
    if os.environ.get('EVALS_SCENARIO') == 'matching_query_history':
        wrapper = query_overlay(tmp, replacements, wrapper)
    copy.write_text(text + wrapper)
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
    hosts = os.environ.get('EVALS_SCENARIO') == 'matching_hosts'
    traces = []
    windows = []
    for label in ['baseline', 'rust_matching'] + (['go_rust', 'rust_go'] if hosts else []):
        run = json.loads((results / (label + '.json')).read_text())
        assert run['status'] == 'passed' and run['commit'] == os.environ['GITHUB_SHA']
        assert len({s['pid'] for s in run['services'].values()}) == 4
        names = {s['name'] for s in run['scenarios'] if s['status'] == 'passed'}
        if polls or restart or dispatch or force or hosts or focus in {'matching_replication', 'matching_query_history'}:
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
    if focus == 'matching_query_history':
        return check_queries(output, traces)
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
                assert calls[method]['matching_hosts', role, code] > 0, method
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
