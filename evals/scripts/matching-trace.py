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
    copy.write_text(text + WRAPPER)
    (tmp / 'matching.json').write_text(json.dumps({'Replace': {str(source): str(copy)}}))


def report(results):
    polls = os.environ['EVALS_SCENARIO'] == 'matching_polls'
    restart = os.environ['EVALS_SCENARIO'] == 'matching_poll_restart'
    proto = (ROOT / 'go/proto/internal' / API).read_text()
    methods = set(re.findall(r'^\s*rpc (\w+)\(', proto, re.M))
    assert len(methods) == 44
    output = results / 'trace'
    traces = []
    windows = []
    for label in ['baseline', 'rust_matching']:
        run = json.loads((results / (label + '.json')).read_text())
        assert run['status'] == 'passed' and run['commit'] == os.environ['GITHUB_SHA']
        assert len({s['pid'] for s in run['services'].values()}) == 4
        names = {s['name'] for s in run['scenarios'] if s['status'] == 'passed'}
        if polls or restart:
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
    go, rust = traces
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
    for task, window in [('Workflow', 'workflow_complete'), ('Activity', 'transfer_dispatch')]:
        for method, role in [(f'Add{task}Task', 'history'), (f'Poll{task}TaskQueue', 'frontend')]:
            assert (window, role, 'OK') in go[method].keys() & rust[method].keys(), method


if __name__ == '__main__':
    {'overlay': overlay, 'report': report}[sys.argv[1]](Path(sys.argv[2]))
