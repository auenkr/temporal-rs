"""Join existing History baseline and peer reports without pooling revisions."""
import csv
import io
import json
import os
from pathlib import Path
import re
import subprocess
import zipfile
from collections import Counter


def require(condition, context):
    if not condition:
        raise RuntimeError(context)


def api(path):
    return subprocess.check_output(['gh', 'api', 'repos/{owner}/{repo}/actions/' + path])


def inventory(run_id, paths):
    require(run_id.isdecimal(), run_id)
    run = json.loads(api(f'runs/{run_id}'))
    require(run['head_sha'] == revision and run['conclusion'] == 'success',
            (run_id, run['head_sha'], run['conclusion']))
    listing = json.loads(api(f'runs/{run_id}/artifacts?per_page=100'))
    require(listing['total_count'] == len(listing['artifacts']), run_id)
    reports = {}
    for artifact in listing['artifacts']:
        print('artifact', run_id, artifact['id'], artifact['name'], artifact['size_in_bytes'], 'expired', artifact['expired'])
        if artifact['expired'] or artifact['size_in_bytes'] > 50_000_000:
            continue
        archive = api(f"artifacts/{artifact['id']}/zip")
        with zipfile.ZipFile(io.BytesIO(archive)) as bundle:
            for entry in bundle.infolist():
                if entry.filename not in paths:
                    continue
                require(entry.filename not in reports and entry.file_size < 5_000_000, entry.filename)
                rows = list(csv.DictReader(io.StringIO(bundle.read(entry).decode()), delimiter='\t'))
                require(len(rows) == 79 and {row['method'] for row in rows} == methods,
                        (run_id, entry.filename, len(rows)))
                reports[entry.filename] = (artifact['id'], rows)
    if not discover:
        require(set(reports) == set(paths), (run_id, list(reports), paths))
    return reports


def record(method, source, scenario, caller, code, message, lane='paired'):
    require(code and scenario and caller and (code != 'OK' or not message), (method, code, message))
    category = lane if lane != 'paired' else ('ok' if code == 'OK' else 'error')
    evidence[method][category].append(dict(**source, scenario=scenario, caller=caller,
                                           code=code, message=message))


require(os.environ.get('GITHUB_ACTIONS') == 'true', 'Actions only')
revision = os.environ['REVISION']
require(re.fullmatch('[0-9a-f]{40}', revision), revision)
pin = '6f1263af4e13f70502187053004d4680d582e043'
for path, expected in [('tested', revision), ('tested/go', pin)]:
    require(subprocess.check_output(['git', '-C', path, 'rev-parse', 'HEAD'], text=True).strip() == expected, path)
proto = Path('tested/go/proto/internal/temporal/server/api/historyservice/v1/service.proto').read_text()
methods = set(re.findall(r'^\s*rpc (\w+)\(', proto, re.M))
require(len(methods) == 79, len(methods))
evidence = {method: {key: [] for key in ('ok', 'error', 'go_only', 'rust_only')}
            for method in sorted(methods)}
windows = {
    'HANDOFF': {'history-baseline/inventory.tsv': 'history_handoff',
                'history-dlq/inventory.tsv': 'history_handoff:legacy_dlq'},
    'SYNC': {'history-baseline/inventory.tsv': 'history_sync'},
    'PEERS': {'history-peers/inventory.tsv': 'all'},
}
discover = os.environ.get('DISCOVER') == 'true'
output = Path('evidence')
output.mkdir(exist_ok=True)
sources = []
if discover:
    listing = json.loads(api(f'runs?head_sha={revision}&per_page=100'))
    require(listing['total_count'] == len(listing['workflow_runs']), 'incomplete run listing')
    scanned = []
    for run in listing['workflow_runs']:
        require(run['head_sha'] == revision, run['id'])
        item = dict(run=str(run['id']), name=run['name'], conclusion=run['conclusion'])
        scanned.append(item)
        print(item)
        if run['conclusion'] != 'success':
            continue
        reports = inventory(item['run'], set().union(*windows.values()))
        item['reports'] = list(reports)
        if 'history-peers/inventory.tsv' in reports:
            sources.append(('PEERS', item['run'], {'history-peers/inventory.tsv': reports['history-peers/inventory.tsv']}))
        direct = 'history-baseline/inventory.tsv'
        if direct in reports:
            if 'history-dlq/inventory.tsv' in reports:
                sources.append(('HANDOFF', item['run'], {name: reports[name] for name in windows['HANDOFF']}))
            elif any(row['method'] == 'SyncActivity' and ['OK', ''] in json.loads(row['go']) for row in reports[direct][1]):
                sources.append(('SYNC', item['run'], {direct: reports[direct]}))
    missing = sorted(set(windows) - {window for window, _, _ in sources})
    discovery = dict(revision=revision, scanned=scanned, missing=missing, compatible=len(sources))
    (output / 'inputs.json').write_text(json.dumps(discovery, indent=2) + '\n')
    print('compatible windows', len(sources), 'missing', missing)
    if not sources:
        print('No compatible inventories; no RPC coverage inferred')
        raise SystemExit(0)
else:
    require(len({os.environ[key] for key in windows}) == 3, 'expected three distinct runs')
    for window, paths in windows.items():
        sources.append((window, os.environ[window], inventory(os.environ[window], paths)))
for window, run_id, reports in sources:
    paths = windows[window]
    for filename, (artifact, rows) in reports.items():
        source = dict(run=run_id, artifact=artifact, inventory=filename, test=paths[filename])
        print(source)
        for row in rows:
            method = row['method']
            if window == 'PEERS':
                for column in ('paired_success', 'paired_exact_error', 'go_only', 'rust_only'):
                    for scenario, caller, code, message in json.loads(row[column]):
                        lane = 'paired' if column.startswith('paired_') else column
                        if lane == 'paired':
                            require((code == 'OK') == (column == 'paired_success'), row)
                        record(method, source, scenario, caller, code, message, lane)
            else:
                outcomes = json.loads(row['go'])
                require(outcomes == json.loads(row['rust']), row)
                require((not outcomes) == (row['paired_outcome'] == 'unobserved'), row)
                if window == 'SYNC' and method == 'SyncActivity':
                    require(['OK', ''] in outcomes, row)
                for code, message in outcomes:
                    record(method, source, paths[filename], 'direct', code, message)

counts = Counter()
with (output / 'methods.tsv').open('w') as table:
    writer = csv.writer(table, delimiter='\t')
    writer.writerow(['method', 'outcome', 'successful_tests', 'rejection_tests', 'unmatched_rows'])
    for method, rows in evidence.items():
        unmatched = len(rows['go_only']) + len(rows['rust_only'])
        outcome = ('success' if rows['ok'] else 'unmatched' if unmatched else
                   'rejection-only' if rows['error'] else 'unobserved')
        counts[outcome] += 1
        tests = [','.join(sorted({item['scenario'] for item in rows[key]})) for key in ('ok', 'error')]
        writer.writerow([method, outcome, *tests, unmatched])
        rows['outcome'] = outcome
        print(method, outcome, *tests, unmatched)
require(counts['success'], counts)
if not discover and revision == '68ee3ba3cefa0f70068e454047a03b6a1b0c14d7':
    require(counts == Counter({'success': 40, 'unobserved': 38, 'rejection-only': 1}), counts)
report = dict(revision=revision, go=pin, counts=counts, methods=evidence)
(output / 'evidence.json').write_text(json.dumps(report, indent=2) + '\n')
print(revision, counts)
