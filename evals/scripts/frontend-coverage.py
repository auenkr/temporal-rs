"""Exact pinned Frontend RPC coverage. Default to failing on any gap."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path

SERVICES = ('temporal.api.workflowservice.v1.WorkflowService',
            'temporal.api.operatorservice.v1.OperatorService',
            'temporal.server.api.adminservice.v1.AdminService')
CODES = set('OK InvalidArgument NotFound AlreadyExists PermissionDenied ResourceExhausted FailedPrecondition Aborted OutOfRange Internal DataLoss Unauthenticated'.split())


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def read_side(directory, side, known):
    folder = directory / side
    result = json.loads((folder / 'result.json').read_text())
    require(result['commit'] == os.environ['GITHUB_SHA'] and result['status'] == 'passed'
            and result['label'] == side, 'wrong revision, label or failed run')
    services = result['services']
    require(set(services) == {'frontend', 'history', 'matching', 'worker'}, services)
    require(len({s['pid'] for s in services.values()}) == 4, services)
    for role, info in services.items():
        impl = side if role == 'frontend' else 'go'
        require(info['impl'] == impl and info['pid'] > 0 and
                info['executable'] == os.environ[impl.upper() + '_SERVER'], info)
    scenarios = {s['name'] for s in result['scenarios'] if s['status'] == 'passed'}
    require(scenarios and len(scenarios) == len(result['scenarios']), 'invalid scenario set')
    proofs = Counter()
    for row in (folder / 'proof.tsv').read_text().splitlines():
        window, pid, exe, inode = row.split('\t')
        require(int(pid) > 0 and int(inode) > 0 and exe == services['frontend']['executable'], row)
        proofs[window] += 1
    require(proofs == Counter({w: 2 for w in scenarios}), proofs)
    calls, disabled = set(), set()
    for row in (folder / 'calls.tsv').read_text().splitlines():
        window, path, code = row.split('\t')
        require(window in scenarios and path in known, row)
        if code == 'Unimplemented':
            disabled.add((directory, window, path, code))
        if code in CODES:
            calls.add((directory, window, path, code))
    require(calls, 'empty trace')
    return scenarios, calls, disabled


def methods(calls):
    return {call[2] for call in calls}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('inventory', type=Path)
    parser.add_argument('directories', nargs='+', type=Path)
    parser.add_argument('--report-only', action='store_true')
    args = parser.parse_args()
    known = set()
    for row in args.inventory.read_text().splitlines():
        path, kind = row.split('\t')
        empty, service, method = path.split('/')
        require(not empty and service in SERVICES and method and kind in ('unary', 'stream') and path not in known, row)
        known.add(path)
    go, rust, disabled = set(), set(), set()
    for directory in args.directories:
        left, a, go_disabled = read_side(directory, 'go', known)
        right, b, rust_disabled = read_side(directory, 'rust', known)
        require(left == right, 'different scenario sets')
        disabled.update(methods(go_disabled & rust_disabled))
        go.update(a)
        rust.update(b)
    paired = methods(go & rust)
    ok = methods(c for c in go & rust if c[-1] == 'OK')
    require(paired, 'no shared method, scenario and status')
    # Remove every observation of one real paired name, then duplicate a different name.
    removed = min(paired)
    reduced = [call for call in rust if call[2] != removed]
    require(reduced and methods(go.intersection(reduced + reduced)) == paired - {removed}, 'missing-method control')
    require(not go.intersection({(d, w + '-negative', p, c) for d, w, p, c in rust}), 'window control')
    print('Negative controls passed, removed', removed)
    for service in SERVICES:
        expected = {p for p in known if p.startswith('/' + service + '/')}
        require(expected, service)
        for label, seen in [('Go', methods(go)), ('Rust', methods(rust)), ('Paired', paired),
                            ('Paired OK', ok)]:
            gaps = sorted(p.split('/')[-1] for p in expected - seen)
            print(service.split('.')[-1], label, f'{len(expected & seen)}/{len(expected)}', 'missing', ' '.join(gaps))
        for label, names in [('Error-only', paired - ok), ('Paired Unimplemented only', disabled - paired)]:
            members = sorted(p.split('/')[-1] for p in expected & names)
            print(service.split('.')[-1], label, len(members), ' '.join(members))
    if known != paired and not args.report_only:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
