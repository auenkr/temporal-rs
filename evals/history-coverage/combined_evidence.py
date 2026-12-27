#!/usr/bin/env python3
"""Combine structured HistoryService evidence from named Actions runs at one commit.

Inputs: runs.tsv written by the workflow (run_id, name, status, conclusion, head_sha, included,
reason), the downloaded artifacts under evidence/<run>/<artifact>/, and the proto at the expected
commit. Only included runs are read. Each pair of go/ and rust/ call files is compared per RPC.

Outputs combined.tsv (one row per RPC), runs_notes.tsv, summary.json. A guard fails the run if
an included run is not completed, successful, at the expected commit, or has no evidence.
"""
import argparse
import collections
import csv
import json
import re
from pathlib import Path

PREFIX = '/temporal.server.api.historyservice.v1.HistoryService/'
HISTORY_ADDR = '127.0.0.1:7234'
UUID = re.compile(r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}')
RPC_COUNT = 79


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def normalize(message):
    return UUID.sub('<uuid>', message)


def proto_rpcs(path):
    names = re.findall(r'^\s*rpc (\w+)\(', path.read_text(), re.M)
    require(len(names) == RPC_COUNT and len(set(names)) == RPC_COUNT, ('rpc count', len(names)))
    return names


def read_runs(path):
    with path.open(newline='') as handle:
        return list(csv.DictReader(handle, delimiter='\t'))


def read_rows(path, known):
    """Structured rows with a method; health and state records are skipped. Peers are recorded."""
    rows, odd_peers = [], []
    for raw in path.read_text(errors='replace').splitlines():
        if not raw.strip():
            continue
        try:
            row = json.loads(raw)
        except ValueError:
            continue
        if 'method' not in row or not str(row.get('method', '')).startswith(PREFIX):
            continue
        name = row['method'][len(PREFIX):]
        if name not in known:
            continue
        if row.get('peer') != HISTORY_ADDR:
            odd_peers.append(row.get('peer', ''))
        rows.append(row)
    return rows, odd_peers


def observe(rows, peer_rows):
    """(caller, code, normalized message) -> count, per RPC."""
    entries = collections.defaultdict(collections.Counter)
    for row in rows:
        key = (row.get('caller', ''), row['code'], normalize(row.get('message', '')))
        entries[row['method'][len(PREFIX):]][key] += 1
    return entries


def pair_sources(evidence_root, run_id):
    """Group call files by the directory that holds go/ and rust/ sides, plus file name."""
    groups = collections.defaultdict(dict)
    root = evidence_root / run_id
    for path in sorted(root.rglob('*.jsonl')):
        side = path.parent.name
        if side not in ('go', 'rust'):
            continue
        base = path.parent.parent.relative_to(root)
        key = (run_id, str(base), path.name)
        groups[key][side] = path
    return groups


def combine(runs, evidence, rpcs):
    known = set(rpcs)
    per_rpc = {r: {'success': [], 'rejections': set(), 'disagree': [], 'sources': []} for r in rpcs}
    included_rows = collections.Counter()
    odd_peers = collections.Counter()
    pair_count = 0
    for run in runs:
        if run['included'] != 'yes':
            continue
        groups = pair_sources(evidence, run['run_id'])
        for key, sides in groups.items():
            if set(sides) != {'go', 'rust'}:
                continue
            pair_count += 1
            label = f"{key[0]}:{key[1]}/{key[2]}"
            go_rows, go_odd = read_rows(sides['go'], known)
            rust_rows, rust_odd = read_rows(sides['rust'], known)
            odd_peers['go'] += len(go_odd)
            odd_peers['rust'] += len(rust_odd)
            included_rows[run['run_id'] + ' go'] += len(go_rows)
            included_rows[run['run_id'] + ' rust'] += len(rust_rows)
            go, rust = observe(go_rows, []), observe(rust_rows, [])
            for rpc in set(go) | set(rust):
                g, r = go.get(rpc, collections.Counter()), rust.get(rpc, collections.Counter())
                per_rpc[rpc]['sources'].append(label)
                if not g or not r:
                    per_rpc[rpc]['disagree'].append(f'{label}:one-sided')
                    continue
                if set(g) != set(r):
                    only_go = sorted(set(g) - set(r))
                    only_rust = sorted(set(r) - set(g))
                    per_rpc[rpc]['disagree'].append(f'{label}:go-only={only_go} rust-only={only_rust}')
                    continue
                for key_ in g:
                    if key_[1] == 'OK':
                        per_rpc[rpc]['success'].append(label)
                    else:
                        per_rpc[rpc]['rejections'].add(key_[1])
    return per_rpc, included_rows, odd_peers, pair_count


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--runs', type=Path, required=True)
    parser.add_argument('--evidence', type=Path, required=True)
    parser.add_argument('--proto', type=Path, required=True)
    parser.add_argument('--expected-sha', required=True)
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    runs = read_runs(args.runs)
    for run in runs:
        if run['included'] == 'yes':
            require(run['head_sha'] == args.expected_sha and run['status'] == 'completed'
                    and run['conclusion'] == 'success', ('included run fails guard', run))
    rpcs = proto_rpcs(args.proto)
    per_rpc, included_rows, odd_peers, pair_count = combine(runs, args.evidence, rpcs)
    included = [r for r in runs if r['included'] == 'yes']
    require(included, 'no included runs; nothing to combine')
    require(pair_count > 0, 'included runs have no go/rust call pairs')

    rows = []
    for rpc in rpcs:
        info = per_rpc[rpc]
        success = sorted(set(info['success']))
        rejections = sorted(info['rejections'])
        if info['disagree']:
            state = 'disagreement'
        elif success and rejections:
            state = 'success+expected-rejection'
        elif success:
            state = 'success'
        elif rejections:
            state = 'rejection-only'
        elif info['sources']:
            state = 'one-sided'
        else:
            state = 'missing-evidence'
        rows.append({'rpc': rpc, 'state': state, 'success_pairs': ';'.join(success),
                     'expected_rejections': ';'.join(rejections),
                     'disagreements': ' | '.join(info['disagree']), 'evidence_pairs': len(set(info['sources']))})

    fields = list(rows[0].keys())
    with (args.out / 'combined.tsv').open('w', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, delimiter='\t')
        writer.writeheader()
        writer.writerows(rows)
    with (args.out / 'runs_notes.tsv').open('w', newline='') as handle:
        writer = csv.writer(handle, delimiter='\t')
        writer.writerow(['run_id', 'name', 'status', 'conclusion', 'head_sha', 'included', 'reason'])
        for r in runs:
            writer.writerow([r['run_id'], r['name'], r['status'], r['conclusion'], r['head_sha'],
                             r['included'], r['reason']])
    states = collections.Counter(r['state'] for r in rows)
    summary = {'expected_sha': args.expected_sha, 'rpc_count': len(rpcs), 'states': dict(states),
               'included_runs': [r['run_id'] for r in included], 'pairs_compared': pair_count,
               'rows_per_side': dict(included_rows), 'odd_peer_rows': dict(odd_peers),
               'excluded_runs': [{'run_id': r['run_id'], 'status': r['status'],
                                  'reason': r['reason']} for r in runs if r['included'] != 'yes']}
    (args.out / 'summary.json').write_text(json.dumps(summary, indent=2, sort_keys=True) + '\n')
    print(json.dumps(summary, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
