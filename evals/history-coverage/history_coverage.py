#!/usr/bin/env python3
"""Independent HistoryService coverage audit at one pinned commit.

Inputs: the pinned checkout (service.proto, the Rust handler, Go production callers)
and the GitHub Actions artifacts named in sources.csv. Every verdict is derived from
the raw call rows. Producer inventories are only cross-checked, never trusted.

Outputs coverage.tsv, gaps.tsv, summary.json and report.md. Every guard raises, so
a failed guard fails the workflow. Runs only on a disposable Actions runner.
"""
import argparse
import collections
import csv
import hashlib
import json
import re
from pathlib import Path

PINNED = '68ee3ba3cefa0f70068e454047a03b6a1b0c14d7'
PINNED_GO = '6f1263af4e13f70502187053004d4680d582e043'
HISTORY_ADDR = '127.0.0.1:7234'
PREFIX = '/temporal.server.api.historyservice.v1.HistoryService/'
PROTO = 'go/proto/internal/temporal/server/api/historyservice/v1/service.proto'
HANDLER = 'rust/crates/temporal-history/src/handler.rs'
SERVICES = {'frontend', 'history', 'matching', 'worker'}
SKIP_DIRS = {'api', 'proto', 'mock', 'mocks', 'gen', 'vendor'}
RPC_COUNT = 79
PRIORITY_ORDER = {'P0': 0, 'P1': 1, 'P2': 2, 'P3': 3, 'covered': 4}
CATEGORY_ORDER = ['DIVERGENT', 'UNTESTED', 'PAIRED_REJECTION_ONLY', 'PAIRED_SUCCESS_ONLY',
                  'PAIRED_SUCCESS_AND_REJECTION']


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def camel_to_snake(name):
    return re.sub(r'(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])', '_', name).lower()


def proto_rpcs(root):
    names = re.findall(r'^\s*rpc (\w+)\(', (root / PROTO).read_text(), re.M)
    require(len(names) == RPC_COUNT and len(set(names)) == RPC_COUNT, ('rpc count', len(names)))
    return names


def handler_impls(root, rpcs):
    text = (root / HANDLER).read_text()
    start = text.index('impl history_service_server::HistoryService for HistoryHandler')
    macro_body = text.index('$(async fn $method')
    listing = text.index('workflow_methods! {')
    explicit = re.findall(r'async fn (\w+)\(', text[start:macro_body])
    listed = re.findall(r'^\s+([a-z][a-z0-9_]*) [A-Za-z0-9]+Request ', text[listing:], re.M)
    require(len(set(explicit)) == len(explicit) and len(set(listed)) == len(listed), 'duplicate handler')
    require(not set(explicit) & set(listed), 'handler listed twice')
    impl = {name: 'explicit' for name in explicit}
    impl.update({name: 'macro' for name in listed})
    expected = {camel_to_snake(name) for name in rpcs}
    require(set(impl) == expected, ('handler mismatch', sorted(set(impl) ^ expected)))
    return {rpc: impl[camel_to_snake(rpc)] for rpc in rpcs}


def go_production_files(root):
    base = root / 'go'
    for path in sorted(base.rglob('*.go')):
        rel = path.relative_to(base)
        if any(part in SKIP_DIRS for part in rel.parts[:-1]):
            continue
        if rel.name.endswith(('_test.go', '.pb.go')) or rel.name.startswith('mock'):
            continue
        yield rel, path


def go_callers(root, rpcs):
    wanted = set(rpcs)
    files = collections.defaultdict(set)
    scanned = 0
    for rel, path in go_production_files(root):
        scanned += 1
        text = path.read_text(errors='replace')
        if rel.parts[:2] == ('client', 'history'):
            pattern = r'\.([A-Z][A-Za-z0-9]+)\('
        else:
            pattern = r'[Hh]istory[A-Za-z]*\.([A-Z][A-Za-z0-9]+)\('
        for name in set(re.findall(pattern, text)) & wanted:
            files[name].add(rel.as_posix())
    require(scanned > 500, ('go files scanned', scanned))
    return files, scanned


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read_jsonl(path, rpcs):
    rows = []
    for raw in path.read_text().splitlines():
        if not raw.strip():
            continue
        row = json.loads(raw)
        if 'method' not in row:
            require('health' in row or 'range_after' in row, ('unexpected record', row))
            continue
        require(row['method'].startswith(PREFIX), ('non-History method', row))
        require(row.get('peer') == HISTORY_ADDR, ('unexpected peer', row))
        require(row['method'][len(PREFIX):] in set(rpcs), ('unknown RPC', row))
        rows.append(row)
    return rows


UUID = re.compile(r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}')


def normalize(message):
    # Error text embeds per-run workflow and run IDs. Compare the template, not the IDs.
    return UUID.sub('<uuid>', message)


def observe(rows, peer):
    entries = {}
    for row in rows:
        method = row['method'][len(PREFIX):]
        message = normalize(row['message'])
        key = (row['caller'], row['code'], message) if peer else (row['code'], message)
        entry = entries.setdefault(method, {'keys': collections.Counter(),
                                            'labels': collections.Counter(), 'scenarios': set()})
        entry['keys'][key] += 1
        entry['labels'][key + (row.get('workflow', ''),)] += 1
        if row.get('scenario'):
            entry['scenarios'].add(row['scenario'])
    return entries


def compare(gentry, rentry, peer):
    gkeys = gentry['keys'] if gentry else collections.Counter()
    rkeys = rentry['keys'] if rentry else collections.Counter()
    if not gkeys and not rkeys:
        return 'absent', []
    if not gkeys or not rkeys:
        return 'one-sided', []
    if set(gkeys) != set(rkeys):
        return 'divergent', []
    flags = []
    if gkeys != rkeys:
        flags.append('count-mismatch')
    # Distinct (key, workflow) labels only. A plain count difference is already count-mismatch.
    if peer and set(gentry['labels']) != set(rentry['labels']):
        flags.append('label-mismatch')
    return 'paired', flags


def check_control(path, side):
    run = json.loads(path.read_text())
    require(run.get('status') == 'passed' and run.get('commit') == PINNED,
            ('control run not pinned or not passed', path.name, run.get('status'), run.get('commit')))
    services = run.get('services', {})
    require(set(services) == SERVICES, ('control services', path.name, sorted(services)))
    for name, info in services.items():
        expected = side if name == 'history' else 'go'
        require(info.get('impl') == expected and info.get('pid', 0) > 0,
                ('control impl', path.name, name, info))
    return {'file': path.name, 'side': side, 'history_impl': services['history']['impl'],
            'all_go': all(info['impl'] == 'go' for info in services.values())}


def read_manifest(path):
    with path.open(newline='') as handle:
        rows = list(csv.DictReader(handle))
    require(rows and {'source', 'kind', 'side', 'run', 'artifact', 'path', 'note'} <= set(rows[0]),
            'manifest columns')
    return rows


def load_sources(manifest, evidence, rpcs):
    grouped = collections.OrderedDict()
    excluded = []
    for row in manifest:
        if row['kind'] == 'excluded':
            excluded.append({k: row[k] for k in ('source', 'run', 'artifact', 'note')})
            continue
        grouped.setdefault(row['source'], []).append(row)
    sources = collections.OrderedDict()
    for sid, rows in grouped.items():
        kinds = {r['kind'] for r in rows if r['kind'].startswith('calls-')}
        require(len(kinds) == 1, ('calls kind', sid, kinds))
        src = {'id': sid, 'peer': kinds == {'calls-peer'}, 'go': {}, 'rust': {}, 'rows': {},
               'controls': [], 'inventory': None, 'files': []}
        for row in rows:
            path = evidence / row['run'] / row['artifact'] / row['path']
            require(path.is_file(), ('missing evidence', sid, str(path)))
            src['files'].append({'source': sid, 'run': row['run'], 'artifact': row['artifact'],
                                 'path': row['path'], 'sha256': sha256(path)})
            if row['kind'].startswith('calls-'):
                parsed = read_jsonl(path, rpcs)
                require(parsed, ('no structured rows', sid, row['side']))
                src[row['side']] = observe(parsed, src['peer'])
                src['rows'][row['side']] = len(parsed)
            elif row['kind'] == 'control':
                src['controls'].append(check_control(path, row['side']))
            elif row['kind'] == 'inventory':
                require(src['inventory'] is None, ('two inventories', sid))
                src['inventory'] = path
            else:
                raise ValueError(('unknown kind', row))
        require(sorted(src['rows']) == ['go', 'rust'], ('calls missing', sid))
        require(sorted(c['side'] for c in src['controls']) == ['go', 'rust'], ('controls', sid))
        sources[sid] = src
    return sources, excluded


def check_inventory(path, src):
    lines = path.read_text().splitlines()
    require(lines[0].split('\t') == ['method', 'rust_handler', 'paired_outcome', 'go', 'rust'],
            'inventory header')
    mismatches = []
    handler_values = collections.Counter()
    for line in lines[1:]:
        method, handler, _outcome, go_blob, rust_blob = line.split('\t')
        handler_values[handler] += 1
        for side, blob in (('go', go_blob), ('rust', rust_blob)):
            want = {(code, normalize(message)) for code, message in json.loads(blob)}
            entry = src[side].get(method)
            have = set(entry['keys']) if entry else set()
            if want != have:
                mismatches.append([src['id'], method, side, sorted(want), sorted(have)])
    return mismatches, dict(handler_values)


def priority(category, callers, direct_ok, flags):
    label = 'label-mismatch' in flags
    if category == 'DIVERGENT':
        level = 'P0'
    elif category == 'UNTESTED':
        level = 'P0' if callers else 'P2'
    elif category == 'PAIRED_SUCCESS_AND_REJECTION':
        level = 'covered' if direct_ok else 'P2'
    else:
        level = 'P1' if callers else 'P3'
    if label and level in ('covered', 'P2', 'P3'):
        level = 'P1'
    return level


def audit(rpcs, impl, callers, sources):
    rows = []
    for rpc in rpcs:
        successes, rejections, issues, flags, per_source = [], [], [], set(), []
        codes, scenarios, divergence = set(), set(), []
        direct_ok = False
        for sid, src in sources.items():
            ge, re_ = src['go'].get(rpc), src['rust'].get(rpc)
            state, sflags = compare(ge, re_, src['peer'])
            if state == 'absent':
                continue
            per_source.append(f'{sid}:{state}' + (f"[{','.join(sflags)}]" if sflags else ''))
            if state in ('one-sided', 'divergent'):
                issues.append(f'{sid}:{state}')
                if state == 'divergent':
                    gonly = sorted(set(ge['keys']) - set(re_['keys']))
                    ronly = sorted(set(re_['keys']) - set(ge['keys']))
                    divergence.append(f'{sid} go-only={gonly} rust-only={ronly}')
                continue
            flags.update(sflags)
            keys = set(ge['keys'])
            if src['peer']:
                scenarios |= ge['scenarios']
            if any(k[-2] == 'OK' for k in keys):
                successes.append(sid)
                direct_ok = direct_ok or not src['peer']
            bad = {k[-2] for k in keys if k[-2] != 'OK'}
            if bad:
                rejections.append(sid)
                codes |= bad
        if issues:
            category = 'DIVERGENT'
        elif successes and rejections:
            category = 'PAIRED_SUCCESS_AND_REJECTION'
        elif successes:
            category = 'PAIRED_SUCCESS_ONLY'
        elif rejections:
            category = 'PAIRED_REJECTION_ONLY'
        else:
            category = 'UNTESTED'
        files = sorted(callers.get(rpc, ()))
        dirs = sorted({'/'.join(p.split('/')[:2]) for p in files})
        rows.append({
            'rpc': rpc, 'snake': camel_to_snake(rpc), 'rust_impl': impl[rpc],
            'go_callers': len(files), 'go_caller_dirs': ';'.join(dirs),
            'category': category,
            'priority': priority(category, len(files), direct_ok, flags),
            'success_sources': ';'.join(successes), 'rejection_sources': ';'.join(rejections),
            'rejection_codes': ';'.join(sorted(codes)), 'issues': ';'.join(issues),
            'flags': ';'.join(sorted(flags)), 'peer_scenarios': ';'.join(sorted(scenarios)),
            'divergence': ' | '.join(divergence), 'per_source': ' | '.join(per_source),
        })
    return rows


def write_tsv(path, rows, fields):
    with path.open('w', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, delimiter='\t')
        writer.writeheader()
        for row in rows:
            writer.writerow({f: row[f] for f in fields})


def render_report(rows, sources, excluded, inventory_notes, scanned):
    by_cat = collections.Counter(r['category'] for r in rows)
    by_pri = collections.Counter(r['priority'] for r in rows)
    lines = ['# HistoryService coverage audit', '',
             f'Pinned commit `{PINNED}`, Go pin `{PINNED_GO}`. Production Go files scanned: {scanned}.', '',
             '## Categories', '', '| category | RPCs |', '| --- | ---: |']
    lines += [f'| {c} | {by_cat.get(c, 0)} |' for c in CATEGORY_ORDER]
    lines += ['', '## Priorities', '', '| priority | RPCs |', '| --- | ---: |']
    lines += [f'| {p} | {by_pri.get(p, 0)} |' for p in PRIORITY_ORDER]
    lines += ['', '## Sources', '', '| source | go rows | rust rows | controls |', '| --- | ---: | ---: | --- |']
    for sid, src in sources.items():
        ctl = ', '.join(f"{c['side']}={c['file']}" for c in src['controls'])
        lines.append(f"| {sid} | {src['rows']['go']} | {src['rows']['rust']} | {ctl} |")
    lines += ['', 'Excluded: ' + '; '.join(f"{e['source']} ({e['note']})" for e in excluded), '']
    for title, cat in (('Untested with production Go callers (P0)', 'UNTESTED'),
                       ('Partial: success only', 'PAIRED_SUCCESS_ONLY'),
                       ('Partial: rejections only', 'PAIRED_REJECTION_ONLY'),
                       ('Exact paired success and rejection', 'PAIRED_SUCCESS_AND_REJECTION'),
                       ('Divergent', 'DIVERGENT')):
        picked = [r for r in rows if r['category'] == cat]
        lines += [f'## {title} ({len(picked)})', '']
        if picked:
            lines += ['| rpc | priority | go callers | rejection codes | flags |', '| --- | --- | ---: | --- | --- |']
            lines += [f"| {r['rpc']} | {r['priority']} | {r['go_callers']} | {r['rejection_codes']} | {r['flags']} |"
                      for r in picked]
            lines += [f"- {r['rpc']}: {r['divergence']}" for r in picked if r['divergence']]
        lines.append('')
    lines += ['## Producer inventory cross-check', '']
    lines += [f'- {sid}: rust_handler values {notes}' for sid, notes in inventory_notes.items()]
    return '\n'.join(lines) + '\n'


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--repo', type=Path, required=True)
    parser.add_argument('--evidence', type=Path, required=True)
    parser.add_argument('--manifest', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    rpcs = proto_rpcs(args.repo)
    impl = handler_impls(args.repo, rpcs)
    callers, scanned = go_callers(args.repo, rpcs)
    sources, excluded = load_sources(read_manifest(args.manifest), args.evidence, rpcs)

    cross, inventory_notes = [], {}
    for sid, src in sources.items():
        if src['inventory']:
            mismatches, notes = check_inventory(src['inventory'], src)
            cross += mismatches
            inventory_notes[sid] = notes
    require(not cross, ('producer inventory disagrees with raw rows', cross[:5]))

    rows = audit(rpcs, impl, callers, sources)
    rows.sort(key=lambda r: (PRIORITY_ORDER[r['priority']], -r['go_callers'], r['rpc']))
    fields = list(rows[0].keys())
    write_tsv(args.out / 'coverage.tsv', rows, fields)
    gaps = [r for r in rows if r['priority'] != 'covered']
    write_tsv(args.out / 'gaps.tsv', gaps, fields)

    summary = {
        'pinned_commit': PINNED, 'pinned_go': PINNED_GO, 'rpc_count': len(rpcs),
        'rust_impl_counts': dict(collections.Counter(impl.values())),
        'go_files_scanned': scanned,
        'categories': {c: sum(1 for r in rows if r['category'] == c) for c in CATEGORY_ORDER},
        'priorities': {p: sum(1 for r in rows if r['priority'] == p) for p in PRIORITY_ORDER},
        'sources': [{'id': sid, 'peer': src['peer'], 'rows': src['rows'], 'controls': src['controls'],
                     'files': src['files']} for sid, src in sources.items()],
        'excluded': excluded,
        'inventory_rust_handler_values': inventory_notes,
    }
    (args.out / 'summary.json').write_text(json.dumps(summary, indent=2, sort_keys=True) + '\n')
    (args.out / 'report.md').write_text(render_report(rows, sources, excluded, inventory_notes, scanned))
    print(json.dumps({'categories': summary['categories'], 'priorities': summary['priorities']}, indent=2))


if __name__ == '__main__':
    main()
