#!/usr/bin/env python3
"""Combine structured HistoryService evidence from named Actions runs at one commit.

Inputs: runs.tsv written by the workflow (run_id, name, status, conclusion, head_sha, included,
reason), the downloaded artifacts under evidence/<run>/<artifact>/, and the proto at the expected
commit. Only included runs are read.

A call file is one-sided when its side is named by an artifact suffix (-go or -rust) or by a
path segment (go/ or rust/). Artifacts with two side tokens are ambiguous and skipped. Files with
one side are paired with the other side by run, base artifact and relative path.

Outputs combined.tsv (one row per RPC), files.tsv (every included file with its method-row count
and how it was classified), runs_notes.tsv, summary.json. Guards fail the run on any included run
that is not completed, successful, and at the expected commit.
"""
import argparse
import collections
import csv
import json
import re
from pathlib import Path

PREFIX = '/temporal.server.api.historyservice.v1.HistoryService/'
HISTORY_ADDR = '127.0.0.1:7234'
PROBE = re.compile(r'stage=(\S+) code=(\w+)')
PROBE_RPC = {'history_terminate_direct': 'TerminateWorkflowExecution',
             'history_unbind_session': 'UnbindSession'}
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


def method_rows(path, known):
    """Rows with a History method. Health and state records have no method and are skipped."""
    rows, odd_peers = [], 0
    for raw in path.read_text(errors='replace').splitlines():
        if not raw.strip():
            continue
        try:
            row = json.loads(raw)
        except ValueError:
            continue
        method = str(row.get('method', ''))
        if not method.startswith(PREFIX) or method[len(PREFIX):] not in known:
            continue
        if row.get('peer') != HISTORY_ADDR:
            odd_peers += 1
        rows.append(row)
    return rows, odd_peers


def classify(artifact, rel):
    """Return (side, pair_key) or (None, reason) for one file inside one artifact."""
    if re.search(r'(?<=[-_])(go|rust)(?=[-_])', artifact):
        return None, 'ambiguous-artifact-name'
    suffix = re.search(r'(?<=[-_])(go|rust)$', artifact)
    if suffix:
        return suffix.group(1), artifact[:suffix.start() - 1] + '|' + rel
    parts = rel.split('/')
    sides = [i for i, p in enumerate(parts[:-1]) if p in ('go', 'rust')]
    if len(sides) != 1:
        return None, 'no-single-side'
    i = sides[0]
    return parts[i], artifact + '|' + '/'.join(parts[:i] + ['<side>'] + parts[i + 1:])


def observe(rows):
    """(caller, code, normalized message) -> count, per RPC."""
    entries = collections.defaultdict(collections.Counter)
    for row in rows:
        key = (row.get('caller', ''), row['code'], normalize(row.get('message', '')))
        entries[row['method'][len(PREFIX):]][key] += 1
    return entries


def scan(runs, evidence, known, samples):
    """Read every included run's files. Return pairs and a per-file inventory.

    Non-JSONL files are not parsed. The first lines of up to two files per artifact and
    suffix are kept in samples, so a parser can be written against real CI output.
    """
    pairs = collections.defaultdict(lambda: {'go': [], 'rust': []})
    inventory = []
    for run in runs:
        if run['included'] != 'yes':
            continue
        root = evidence / run['run_id']
        for artifact_dir in sorted(p for p in root.iterdir() if p.is_dir()):
            artifact = artifact_dir.name
            for path in sorted(p for p in artifact_dir.rglob('*') if p.is_file()):
                rel = path.relative_to(artifact_dir).as_posix()
                rows, odd = ([], 0)
                if path.name.endswith('-probes.log') and rel.split('/')[0] in PROBE_RPC:
                    # Direct probes print "stage=<name> code=<gRPC code>" per RPC outcome.
                    side = path.name.split('-')[0]
                    dirname = rel.split('/')[0]
                    text = path.read_text(errors='replace')
                    probe_rows = []
                    for line in text.splitlines():
                        match = PROBE.search(line)
                        if match:
                            probe_rows.append({'method': PREFIX + PROBE_RPC[dirname], 'code': match.group(2),
                                               'message': match.group(1), 'caller': '', 'peer': HISTORY_ADDR})
                    if not probe_rows:
                        samples['text'].append(f'== unmatched probe lines {rel}')
                        samples['text'].extend(line[:220] for line in text.splitlines()[:4])
                    if side in ('go', 'rust') and probe_rows:
                        pairs[(run['run_id'], f'probe|{artifact}|{dirname}')][side].append(probe_rows)
                    inventory.append({'run_id': run['run_id'], 'artifact': artifact, 'file': rel,
                                      'bytes': path.stat().st_size, 'method_rows': len(probe_rows),
                                      'odd_peer_rows': 0, 'classified': f'probe-{side}'})
                    continue
                if path.suffix == '.jsonl':
                    rows, odd = method_rows(path, known)
                elif path.suffix != '' and samples[(run['run_id'], artifact, path.suffix)] < 2:
                    samples[(run['run_id'], artifact, path.suffix)] += 1
                    lines = path.read_text(errors='replace').splitlines()[:8]
                    samples.setdefault('text', []).append(
                        f"== {run['run_id']} {artifact} {rel} ({path.stat().st_size} bytes)")
                    samples['text'].extend(line[:220] for line in lines)
                side, key = classify(artifact, rel) if rows else (None, 'no-method-rows')
                inventory.append({'run_id': run['run_id'], 'artifact': artifact, 'file': rel,
                                  'bytes': path.stat().st_size, 'method_rows': len(rows),
                                  'odd_peer_rows': odd,
                                  'classified': side or key})
                if side is None:
                    continue
                pairs[(run['run_id'], key)][side].append(rows)
    return pairs, inventory


def combine(pairs, rpcs):
    known = set(rpcs)
    per_rpc = {r: {'success': set(), 'rejections': set(), 'disagree': [], 'pairs': set()} for r in rpcs}
    compared = 0
    for (run_id, key), sides in sorted(pairs.items()):
        if not sides['go'] or not sides['rust']:
            # One side only: every RPC in it is a disagreement with missing evidence.
            for rows in sides['go'] + sides['rust']:
                for rpc in {r['method'][len(PREFIX):] for r in rows} & known:
                    per_rpc[rpc]['disagree'].append(f'{run_id}:{key}:one-sided')
            continue
        compared += 1
        label = f'{run_id}:{key}'
        go_rows = [r for rows in sides['go'] for r in rows]
        rust_rows = [r for rows in sides['rust'] for r in rows]
        go, rust = observe(go_rows), observe(rust_rows)
        for rpc in set(go) | set(rust):
            per_rpc[rpc]['pairs'].add(label)
            g, r = go.get(rpc, collections.Counter()), rust.get(rpc, collections.Counter())
            if not g or not r:
                per_rpc[rpc]['disagree'].append(f'{label}:one-sided')
                continue
            if set(g) != set(r):
                per_rpc[rpc]['disagree'].append(
                    f'{label}:go-only={sorted(set(g) - set(r))} rust-only={sorted(set(r) - set(g))}')
                continue
            for key_ in g:
                if key_[1] == 'OK':
                    per_rpc[rpc]['success'].add(label)
                else:
                    per_rpc[rpc]['rejections'].add(key_[1])
    return per_rpc, compared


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
    included = [r for r in runs if r['included'] == 'yes']
    require(included, 'no included runs; nothing to combine')
    rpcs = proto_rpcs(args.proto)

    samples = collections.defaultdict(int)
    pairs, inventory = scan(runs, args.evidence, set(rpcs), samples)
    per_rpc, compared = combine(pairs, rpcs)
    require(compared > 0, 'included runs have no go/rust call pairs')
    (args.out / 'samples.txt').write_text('\n'.join(samples.get('text', [])) + '\n')

    rows = []
    for rpc in rpcs:
        info = per_rpc[rpc]
        success = sorted(info['success'])
        rejections = sorted(info['rejections'])
        if info['disagree']:
            state = 'disagreement'
        elif success and rejections:
            state = 'success+expected-rejection'
        elif success:
            state = 'success'
        elif rejections:
            state = 'rejection-only'
        else:
            state = 'missing-evidence'
        rows.append({'rpc': rpc, 'state': state, 'success_pairs': ';'.join(success),
                     'expected_rejections': ';'.join(rejections),
                     'disagreements': ' | '.join(sorted(set(info['disagree']))),
                     'evidence_pairs': len(info['pairs'])})

    def write(name, fields, data):
        with (args.out / name).open('w', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=fields, delimiter='\t')
            writer.writeheader()
            writer.writerows(data)

    write('combined.tsv', list(rows[0].keys()), rows)
    write('files.tsv', list(inventory[0].keys()) if inventory else ['run_id'], inventory)
    write('runs_notes.tsv', ['run_id', 'name', 'status', 'conclusion', 'head_sha', 'included', 'reason'], runs)
    states = collections.Counter(r['state'] for r in rows)
    summary = {'expected_sha': args.expected_sha, 'rpc_count': len(rpcs), 'states': dict(states),
               'included_runs': [r['run_id'] for r in included], 'pairs_compared': compared,
               'files_scanned': len(inventory),
               'excluded_runs': [{'run_id': r['run_id'], 'status': r['status'], 'reason': r['reason']}
                                 for r in runs if r['included'] != 'yes']}
    (args.out / 'summary.json').write_text(json.dumps(summary, indent=2, sort_keys=True) + '\n')
    print(json.dumps(summary, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
