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


def measure(root, arm, restart):
    folder = root / arm
    stopped = load(folder / 'stopped.json')
    ids = load(folder / 'runs.json')
    job = load(folder / 'batch.json')
    before = load(folder / 'before.json')['worker']
    after = load(folder / 'after.json')['worker']
    ns = before['namespace']
    first = 'go' if arm == 'gggg' else 'rust'
    require(before['impl'] == first and (first == after['impl']) == restart, 'wrong direction')
    targets = {f'target-{i}' for i in range(1, 12)}
    require(set(ids) == targets | {'cancel-job', 'control', 'targetX-1'} and
            len(set(ids.values())) == 14, 'wrong run set')
    selected = {f'{ns}-{name}/{ids[name]}' for name in targets}
    proof = load(folder / 'preflight.json')
    pairs = [f'{key}/{value}' for page in proof['selected'] for key, value in page.items()]
    require(len(pairs) == 11 and set(pairs) == selected and job['query'] == proof['query'], 'selection')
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
    lengths = retry_pages(folder, ns, job['query'], stopped, selected)
    saved, visible = stopped['SuccessCount'], stopped['Visible']
    reported = int(job['completeOperationCount'])
    return dict(direction=first + ' → ' + after['impl'], saved=saved, visible=visible,
                retry_pages=lengths, retried=sum(lengths), reported=reported, canceled=canceled,
                gap=canceled-reported, namespace=ns, runs=list(ids.values()))


def replay(root, mode, meta):
    env = dict(os.environ, CANARY_BATCH_RESTART=str(mode == 'restart').lower(),
               CANARY_BATCH_ALIGNED=str(mode == 'aligned').lower())
    for flag in ('SWAP', 'CHAIN', 'CAP', 'QUERY'):
        env['CANARY_BATCH_' + flag] = 'true'
    # The original checker writes comparison.json on success. Use a private output directory.
    with tempfile.TemporaryDirectory() as tmp:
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
            require(any(line.startswith(arm + ' ') and 'chain_rejections=9' in line for line in original),
                    'missing original success evidence')
    require((result.returncode == 0 and not failed) or
            (result.returncode == 1 and failed and
             result.stderr.rstrip().endswith(f"ValueError: failed arms {sorted(failed)}")),
            f'{mode} incomplete or unexpected strict result, inspect strict log')
    require(meta['conclusion'] == ('failure' if failed else 'success'), 'source/replay mismatch')
    for arm in ('gggg', 'gggr'):
        source = dict(mode=mode, source=meta['id'], revision=meta['head_sha'], artifact=meta['artifact'],
                      conclusion=meta['conclusion'], arm=arm)
        if failed.get(arm) == "'after.json'":
            require(not (root / arm / 'after.json').exists(), 'unexpected replacement manifest')
            owner = load(root / arm / 'before.json')['worker']['impl']
            yield dict(**source, direction=owner + ' → unverified', strict='FAIL — incomplete after.json',
                       saved=None, visible=None, retry_pages=None, retried=None, reported=None,
                       canceled=None, gap=None)
            continue
        row = measure(root, arm, mode == 'restart')
        require((row['reported'] != 11) == (arm in failed), 'strict result mismatch')
        yield dict(**source, strict='FAIL — job result' if arm in failed else 'PASS', **row)


if __name__ == '__main__':
    require(os.environ.get('GITHUB_ACTIONS') == 'true', 'Actions only')
    BASE, OUT = map(Path, sys.argv[1:])
    OUT.mkdir(exist_ok=True)
    rows, seen, namespaces = [], set(), set()
    for mode in ('handoff', 'restart', 'aligned'):
        meta = load(BASE / (mode + '.json'))
        for row in replay(BASE / mode, mode, meta):
            if row['retry_pages'] is not None:
                require(row['namespace'] not in namespaces and seen.isdisjoint(row['runs']), 'reused evidence')
                namespaces.add(row.pop('namespace'))
                seen.update(row.pop('runs'))
            rows.append(row)
    (OUT / 'counts.json').write_text(json.dumps(rows, indent=2) + '\n')
    print('| Source | Worker | Saved | Visible | Retry pages | Retried | Reported | Canceled | Shortfall | Strict |')
    print('|---|---|---:|---:|---|---:|---:|---:|---:|---|')
    for r in rows:
        pages = '+'.join(map(str, r['retry_pages'] or [])) or '—'
        r = {k: '—' if v is None else v for k, v in r.items()}
        print(f"| {r['mode']} {r['source']} ({r['conclusion']}) | {r['direction']} | {r['saved']} | {r['visible']} | "
              f"{pages} | {r['retried']} | {r['reported']} | {r['canceled']} | {r['gap']} | {r['strict']} |")
