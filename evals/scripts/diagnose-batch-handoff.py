"""Actions-only retained batch accounting report. Never change the strict checker."""
import base64
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
sdk = runpy.run_path(str(HERE / 'check-sdk-canary.py'))
load, require = sdk['load'], sdk['require']


def retry_pages(folder, ns, query, stopped, expected):
    log, = folder.glob('*-frontend-go.log')
    key = f"({query}) AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')".encode().hex()
    lines = log.read_text().splitlines()

    def records(tag):
        prefix = f'{tag} {ns} {key} '
        return [line[len(prefix):].split(' ') for line in lines if line.startswith(prefix)]

    pages, times = records('batch-page'), records('batch-at')
    require(len(pages) == len(times) > 0, 'incomplete page evidence')
    split = sum(int(t) < stopped['At'] for t, _ in times)
    cut = stopped['CurrentPage']
    require(0 < cut <= split < len(pages), 'no retry boundary')
    cursor = base64.b64decode(stopped['PageToken'], validate=True).hex()
    require(cursor and pages[cut - 1][2] == cursor, 'wrong saved cursor')
    saved = [pair for page in pages[:cut] for pair in page[3].rstrip(',').split(',')]
    require(len(set(saved)) == len(saved) == stopped['SuccessCount'] and set(saved) <= expected,
            'invalid saved targets')
    expected = expected - set(saved)
    # Prefetched pages between cut and split are not checkpointed work.
    seen = set()
    lengths = []
    for size, incoming, outgoing, items in pages[split:]:
        require(size == '1000' and incoming == cursor and cursor and cursor not in seen,
                'broken retry cursor')
        seen.add(cursor)
        cursor = outgoing
        pairs = items.rstrip(',').split(',') if items else []
        require(len(pairs) <= 2 and (pairs or not outgoing), 'invalid retry page')
        require(set(pairs) <= expected and len(set(pairs)) == len(pairs), 'unexpected retry target')
        expected.difference_update(pairs)
        lengths.append(len(pairs))
    require(not cursor, 'incomplete retry')
    return lengths


def measure(root, arm, mode):
    folder = root / arm
    stopped = load(folder / 'stopped.json')
    ids = load(folder / 'runs.json')
    job = load(folder / 'batch.json')
    before = load(folder / 'before.json')['worker']
    after = load(folder / 'after.json')['worker']
    ns = before['namespace']
    first = 'go' if arm == 'gggg' else 'rust'
    require(before['impl'] == first and (first == after['impl']) == (mode == 'restart'), 'wrong direction')
    targets = {f'target-{i}' for i in range(1, 12)}
    require(set(ids) == targets | {'cancel-job', 'control', 'targetX-1'} and
            len(set(ids.values())) == 14, 'wrong run set')
    selected = {f'{ns}-{name}/{ids[name]}' for name in targets}
    proof = load(folder / 'preflight.json')
    pairs = [f'{key}/{value}' for page in proof['selected'] for key, value in page.items()]
    require(len(pairs) == 11 and set(pairs) == selected, 'selection')
    if mode == 'explicit':
        executions = [f"{e['businessId']}/{e['runId']}" for e in job['executions']]
        require(not job.get('query') and len(executions) == 11 and set(executions) == selected, 'explicit IDs')
    else:
        require(job['query'] == proof['query'], 'query mismatch')
    require(job['state'] == 'BATCH_OPERATION_STATE_COMPLETED' and
            job['jobId'] == ns + '-cancel-job' and int(job.get('failureOperationCount', 0)) == 0,
            'job identity or errors')
    canceled = 0
    for name, run in ids.items():
        events = load(folder / (run + '.json'))['events']
        requests = [e for e in events if 'workflowExecutionCancelRequestedEventAttributes' in e]
        terminal = events[-1]['eventType']
        require(len(requests) == int(name in targets) and terminal ==
                'EVENT_TYPE_WORKFLOW_EXECUTION_' + ('CANCELED' if name in targets else 'COMPLETED'),
                'terminal mismatch')
        canceled += len(requests)
    sql = (root / f'sql-{arm}.txt').read_text().splitlines()
    require(sql.count(f'{arm} SQL verified executions=14 current=14 histories=14 visibility=14 canceled=11 completed=3') == 1,
            'missing stopped SQL')
    lengths = None
    if mode != 'explicit':
        lengths = retry_pages(folder, ns, job['query'], stopped, selected)
        retried = sum(lengths)
    extra = {}
    if mode in ('aligned', 'aligned_rust', 'explicit'):
        log, = folder.glob('*-frontend-go.log')
        calls = [line.split() for line in log.read_text().splitlines() if line.startswith('batch-forward ')]
        early = [c for c in calls if int(c[4]) < stopped['At']]
        late = [c for c in calls if int(c[4]) > stopped['At']]
        require(len(early) + len(late) == len(calls), 'ambiguous stop time')
        extra = dict(forwarded=[len(early), len(late)], held_aborted=len(list(folder.glob('aborted-*'))))
        if mode == 'explicit':
            repeated = {(c[3], c[5]) for c in early} & {(c[3], c[5]) for c in late}
            require(len(repeated) == 3 and len(late) == 11, 'explicit request replay')
            extra['stable_ids'] = len(repeated)
            retried = len(late)
        else:
            require(len(late) == retried, 'query retry mismatch')
    saved, visible = stopped['SuccessCount'], stopped['Visible']
    reported = int(job['completeOperationCount'])
    return dict(direction=first + ' → ' + after['impl'], saved=saved, visible=visible,
                retry_pages=lengths, retried=retried,
                reported=reported, canceled=canceled, gap=canceled-reported,
                namespace=ns, runs=list(ids.values()), **extra)


def retained_go(root):
    prior = root.parent / 'aligned'
    meta = load(prior.with_suffix('.json'))
    ref = load(root / 'retained-meta.json')
    require((ref['id'], ref['digest'], ref['workflow_run']['id'], ref['workflow_run']['head_sha']) ==
            (meta['artifact'], meta['digest'], meta['id'], meta['head_sha']), 'wrong retained Go archive')
    require((prior / 'hostname.txt').read_bytes() == (root / 'hostname.txt').read_bytes(), 'hostname mismatch')
    require(not (root / 'gggg').exists(), 'ambiguous Go producer')
    return prior / 'gggg'


def replay(root, mode, meta):
    env = dict(os.environ, CANARY_BATCH_RESTART=str(mode == 'restart').lower(),
               CANARY_BATCH_ALIGNED=str(mode in ('aligned', 'aligned_rust', 'explicit')).lower(),
               CANARY_BATCH_EXPLICIT_SWAP=str(mode == 'explicit').lower())
    for flag in ('SWAP', 'CHAIN', 'CAP', 'QUERY'):
        env['CANARY_BATCH_' + flag] = 'true'
    # The original checker writes comparison.json on success. Use a private output directory.
    with tempfile.TemporaryDirectory() as tmp:
        if mode == 'aligned_rust':
            (Path(tmp) / 'gggg').symlink_to(retained_go(root).resolve())
        for source in root.iterdir():
            if source.name != 'comparison.json':
                (Path(tmp) / source.name).symlink_to(source.resolve())
        result = subprocess.run([sys.executable, HERE / 'check-batch-cancel.py', tmp], env=env,
                                text=True, capture_output=True)
    (OUT / (mode + '-strict.txt')).write_text(result.stdout + result.stderr)
    original = (root / 'summary.txt').read_text().splitlines()
    failed = {}
    for arm in ('gggg', 'gggr'):
        prefix = arm + ' handoff failed '
        reasons = [line[len(prefix):] for line in result.stdout.splitlines() if line.startswith(prefix)]
        require(reasons == [line[len(prefix):] for line in original if line.startswith(prefix)],
                'source and replay errors differ')
        if reasons:
            require(reasons in (['job result'], ["'after.json'"]), 'unexpected strict failure')
            failed[arm] = reasons[0]
        else:
            marker = 'wrong explicit run rejected exclusions=2' if mode == 'explicit' else 'chain_rejections=9'
            for lines in (original, result.stdout.splitlines()):
                require(any(line.startswith(arm + ' ') and marker in line for line in lines),
                        'missing success evidence')
    require((result.returncode == 0 and not failed) or
            (result.returncode == 1 and failed and
             result.stderr.rstrip().endswith(f"ValueError: failed arms {sorted(failed)}")),
            f'{mode} incomplete or unexpected strict result, inspect strict log')
    require(meta['conclusion'] == ('failure' if failed else 'success'), 'source/replay mismatch')
    for arm in ('gggg', 'gggr'):
        if mode == 'aligned_rust' and arm == 'gggg':
            require(arm not in failed, 'retained Go arm failed')
            continue  # Already counted under the original producer.
        source = dict(mode=mode, source=meta['id'], revision=meta['head_sha'], artifact=meta['artifact'],
                      conclusion=meta['conclusion'], arm=arm)
        if failed.get(arm) == "'after.json'":
            require(not (root / arm / 'after.json').exists(), 'unexpected replacement manifest')
            owner = load(root / arm / 'before.json')['worker']['impl']
            yield dict(**source, direction=owner + ' → unverified', strict='FAIL — incomplete after.json',
                       saved=None, visible=None, retry_pages=None, retried=None, reported=None,
                       canceled=None, gap=None)
            continue
        row = measure(root, arm, mode)
        require((row['reported'] != 11) == (arm in failed), 'strict result mismatch')
        yield dict(**source, strict='FAIL — job result' if arm in failed else 'PASS', **row)


if __name__ == '__main__':
    require(os.environ.get('GITHUB_ACTIONS') == 'true', 'Actions only')
    BASE, OUT = map(Path, sys.argv[1:])
    OUT.mkdir(exist_ok=True)
    rows, seen, namespaces = [], set(), set()
    for mode in ('handoff', 'restart', 'aligned', 'aligned_rust', 'explicit'):
        meta = load(BASE / (mode + '.json'))
        for row in replay(BASE / mode, mode, meta):
            if row['reported'] is not None:
                require(row['namespace'] not in namespaces and seen.isdisjoint(row['runs']), 'reused evidence')
                namespaces.add(row.pop('namespace'))
                seen.update(row.pop('runs'))
            rows.append(row)
    (OUT / 'counts.json').write_text(json.dumps(rows, indent=2) + '\n')
    print('| Source | Worker | Saved | Visible | Retry pages | Retried | Forwarded | Held/aborted | Stable IDs | Reported | Canceled | Shortfall | Strict |')
    print('|---|---|---:|---:|---|---:|---|---:|---:|---:|---:|---:|---|')
    for r in rows:
        pages = '+'.join(map(str, r['retry_pages'] or [])) or '—'
        forwarded = '+'.join(map(str, r.get('forwarded', []))) or '—'
        r = {k: '—' if v is None else v for k, v in r.items()}
        print(f"| {r['mode']} {r['source']} ({r['conclusion']}) | {r['direction']} | {r['saved']} | {r['visible']} | "
              f"{pages} | {r['retried']} | {forwarded} | {r.get('held_aborted', '—')} | {r.get('stable_ids', '—')} | "
              f"{r['reported']} | {r['canceled']} | {r['gap']} | {r['strict']} |")
