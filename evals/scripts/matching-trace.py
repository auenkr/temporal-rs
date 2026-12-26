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
	probe := false
	if req, ok := args.(*AddWorkflowTaskRequest); ok && string(window) == "matching_post_exit" && c.caller == "history" {
		id := req.GetExecution().GetWorkflowId()
		probe = len(id) >= 10 && id[:10] == "post-exit-"
	}
	// Temporal's Go errorInterceptor converts gRPC errors to service errors.
	// Capture the final unary transport status before that conversion.
	finished := make(chan string, 1)
	opts = append(opts, grpc.OnFinish(func(e error) { finished <- status.Code(e).String() }))
	err = c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	var code string
	select {
	case code = <-finished:
	default:
		code = "NoFinish" + status.Code(err).String()
	}
	end, readErr := os.ReadFile(c.dir + "/window")
	if os.IsNotExist(readErr) {
		end = []byte("outside")
	} else if readErr != nil {
		panic(readErr)
	}
	phase := "normal"
	if _, statErr := os.Stat(c.dir + "/stopping"); statErr == nil {
		phase = "stopping"
	} else if !os.IsNotExist(statErr) {
		panic(statErr)
	}
	if probe {
		phase = "recovery"
		if _, statErr := os.Stat(c.dir + "/offline"); statErr == nil {
			phase = "offline"
		} else if !os.IsNotExist(statErr) {
			panic(statErr)
		}
	}
	out, openErr := os.OpenFile(c.dir+"/calls.tsv", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if openErr != nil {
		panic(openErr)
	}
	if _, writeErr := out.WriteString(string(window)+"\t"+c.caller+"\t"+method+"\t"+code+"\t"+string(end)+"\t"+phase+"\n"); writeErr != nil {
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
    proto = (ROOT / 'go/proto/internal' / API).read_text()
    methods = set(re.findall(r'^\s*rpc (\w+)\(', proto, re.M))
    assert len(methods) == 44
    output = results / 'trace'
    traces = []
    focused = os.environ['EVALS_SCENARIO'] == 'matching_post_exit'
    windows = []
    finishes = []
    for label in ['baseline', 'rust_matching']:
        run = json.loads((results / (label + '.json')).read_text())
        assert run['status'] == 'passed' and run['commit'] == os.environ['GITHUB_SHA']
        assert len({s['pid'] for s in run['services'].values()}) == 4
        names = {s['name'] for s in run['scenarios'] if s['status'] == 'passed'}
        assert len(names) == len(run['scenarios']) == (1 if focused else 22)
        windows.append(names)
        calls = collections.defaultdict(collections.Counter)
        ends = collections.Counter()
        retries = []
        offline = 0
        for line in (output / label / 'calls.tsv').read_text().splitlines():
            scenario, caller, path, code, end, phase = line.split('\t')
            method = path.removeprefix(PREFIX)
            assert path.startswith(PREFIX) and method in methods and scenario in names
            assert caller in {'evals', 'history', 'frontend', 'worker'} and code.isalpha()
            calls[method][scenario, caller, code] += 1
            ends[method, end, phase, code] += 1
            if phase in ('offline', 'recovery'):
                assert method == 'AddWorkflowTask' and caller == 'history'
                if phase == 'offline':
                    assert code == 'Unavailable', code
                    offline += 1
                elif code == 'OK':
                    # Membership may defer History dispatch entirely while the only host is down.
                    retries.append(offline)
                    offline = 0
                else:
                    assert code == 'Unavailable', code
        if focused:
            print(label, 'offline failures before each successful add', retries)
            iterations = int(os.environ['ITERATIONS'])
            assert len(retries) == iterations and not offline
            direct = calls['AddWorkflowTask']
            assert direct['matching_post_exit', 'evals', 'Unavailable'] == iterations * 4
            assert direct['matching_post_exit', 'evals', 'OK'] == iterations
        finishes.append(ends)
        traces.append(calls)
    with (output / 'completion.tsv').open('w') as f:
        print('rpc\tfinish\tphase\tstatus\tgo\trust', file=f)
        a, b = finishes
        for key in sorted(a.keys() | b.keys()):
            print(*key, a[key], b[key], sep='\t', file=f)
    assert windows[0] == windows[1]
    go, rust = traces
    observed = set(go) | set(rust)
    compared = {m for m in observed if go[m].keys() & rust[m].keys()}
    exact = {m for m in compared if go[m].keys() == rust[m].keys()}
    lines = ['## Matching client status coverage', os.environ['GITHUB_SHA'],
             f'{len(observed)}/44 observed, {len(compared)} with a shared window/caller/status, '
             f'{len(exact)} identical sets, {len(methods - observed)} untested.',
             'Windows mark call start and include background work. Counts include retries. '
             'NoFinish denotes a missing transport callback. Statuses cannot establish response equality or receipt.', '',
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
    if focused:
        return
    for task, window in [('Workflow', 'workflow_complete'), ('Activity', 'transfer_dispatch')]:
        for method, role in [(f'Add{task}Task', 'history'), (f'Poll{task}TaskQueue', 'frontend')]:
            assert (window, role, 'OK') in go[method].keys() & rust[method].keys(), method


if __name__ == '__main__':
    {'overlay': overlay, 'report': report}[sys.argv[1]](Path(sys.argv[2]))
