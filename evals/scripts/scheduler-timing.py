"""Fixed sample count, fresh processes and databases, no retry of failed samples."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import traceback

def delete_loss(folder):
    folder.mkdir()
    outcomes = {}
    for side in ('go', 'rust'):
        try:
            outcomes[side] = sample(1, folder, side)
        except Exception:
            traceback.print_exc()
    print('delete loss outcomes', outcomes, flush=True)
    (folder / 'comparison.json').write_text(json.dumps(outcomes, indent=2))
    assert len(outcomes) == 2 and outcomes['go'] == outcomes['rust']


def delete_result(folder, side, label, console, returncode):
    text = console.read_text()
    print(side, text[-3000:], flush=True)
    assert returncode == 0 and text.count('delete-loss upstream=OK committed=true') == 1
    assert text.count('closed=true actions=1 targets=1') == 1
    replay, = re.findall(r'delete-loss client=Unavailable replay=(\w+)', text)
    assert replay == 'NotFound' and text.count('delete-loss missing=NotFound ') == 1
    run = json.loads((folder / (label + '.json')).read_text())
    peers = folder / 'history-peers' / side
    proof = json.loads((peers / 'scheduler_delete_loss' / 'history-baseline' / side / 'target.json').read_text())
    assert proof['commit'] == run['commit'] == os.environ['GITHUB_SHA']
    assert proof['listener']['address'] == '127.0.0.1:7234'
    for name in ('frontend', 'history', 'worker', 'matching'):
        assert proof['services'][name]['impl'] == (side if name == 'history' else 'go')
        assert proof['services'][name]['pid'] == run['services'][name]['pid']
    calls = [c for c in map(json.loads, (peers / 'calls.jsonl').read_text().splitlines())
             if c['method'].endswith('/DeleteSchedule')]
    print(side, calls, flush=True)
    assert [c['code'] for c in calls] == ['OK', 'FailedPrecondition', 'NotFound']
    assert calls[1]['message'] == 'schedule closed'
    assert all(c['scenario'] == 'scheduler_delete_loss' and c['caller'] == 'frontend'
               and c['peer'] == '127.0.0.1:7234' for c in calls)
    return dict(client='Unavailable', replay=replay, missing='NotFound', history=[c['code'] for c in calls],
                closed=True, actions=1, targets=1)


def cleanup_report(folder, side, events, calls, launch, connected, returncode):
    from datetime import datetime, timedelta
    submitted = [t for t, msg in events if msg == 'public-delete']
    results = [(t, msg) for t, msg in events if msg.startswith('delete-result ')]
    invokes = [t for t, msg in events if msg.endswith('/DeleteSchedule')]
    deletes = [c for c in map(json.loads, calls) if c['scenario'] == 'scheduler_unlimited_replay'
               and c['method'].endswith('/DeleteSchedule')]
    snapshots = json.loads((folder / f'{side}-durable.json').read_text())
    observations = []
    for snap in snapshots:
        first = datetime.fromisoformat(snap['first'])
        ticks = []
        for key, runs in snap['targets'].items():
            at = datetime.fromisoformat(key.split('-target-')[1])
            if len(runs) == 1 and runs == snap['recorded'].get(key):
                ticks.append(1 + (at - first) // timedelta(seconds=15))
        observations.append(dict(at=snap['at'], original=snap['roots'] == [snap['seed']],
                                 closed=snap['closed'] if snap['roots'] else None,
                                 actions=snap['actions'], matched_ticks=sorted(ticks),
                                 duplicates=snap['duplicates']))
    evidence = dict(submitted=submitted, results=results, invokes=invokes, attempts=deletes,
                    launch=launch, connected=connected, observations=observations)
    (folder / f'{side}-cleanup.json').write_text(json.dumps(evidence, indent=2))
    print('cleanup', folder.name, side, evidence, flush=True)
    assert len(submitted) == len(results) == 1 and len(invokes) == len(deletes)
    assert all(submitted[0] <= t <= results[0][0] for t in invokes)
    assert len(observations) == (3 if returncode else 1)
    assert all(o['original'] and not o['duplicates'] for o in observations)
    if not returncode:
        assert observations[0]['closed'] and observations[0]['matched_ticks'] == [1, 2, 3, 4]
        assert any(c['code'] == 'OK' and c['peer'] == '127.0.0.1:7234' for c in deletes)


summary = ['|Pair|History|Last refused dial ms|Connected ms|Ready ms|Public create ms|First invoke ms|Channel|Attempts|Strict|',
           '|---|---|---:|---:|---:|---:|---:|---|---|---|']


def sample(pair, folder, side):
    label = 'baseline' if side == 'go' else 'rust_history'
    db = f'timing_{pair}_{side}'
    env = dict(os.environ, RESULTS=str(folder), HISTORY_IMPL=side, FRONTEND_IMPL='go',
               WORKER_IMPL='go', MATCHING_IMPL='go', SCHEDULER_TIMING='1',
               DBNAME='temporal_' + db, VISIBILITY_DBNAME='temporal_visibility_' + db)
    logs = folder / (label + '-logs')
    console = folder / (side + '.log')
    with console.open('w') as out:
        subprocess.run(['bash', 'scripts/setup-evals.sh', env['DBNAME'], env['VISIBILITY_DBNAME']],
                       env=env, stdout=out, stderr=subprocess.STDOUT, check=True)
        result = subprocess.run(['../bin/evals', 'run', '-label', label, '-iterations', '1',
                                 '-out', folder / (label + '.json'), '-logs', logs],
                                env=env, stdout=out, stderr=subprocess.STDOUT)
    if os.getenv("SCHEDULER_DELETE_LOSS") == "true":
        return delete_result(folder, side, label, console, result.returncode)
    if os.getenv("SCHEDULER_CLEANUP_OBSERVE") == "true" or (os.getenv("SCHEDULER_DURABLE") == "true" and "public-result connection error" in console.read_text()):
        snapshots = [json.loads(line[8:]) for line in console.read_text().splitlines() if line.startswith("durable ")]
        (folder / f"{side}-durable.json").write_text(json.dumps(snapshots, indent=2))
        for snap in snapshots:
            print("durable", pair, side, snap, flush=True)
        if os.getenv("SCHEDULER_CLEANUP_OBSERVE") != "true" and len(snapshots) != 2:
            print("Missing durable observations", pair, side, flush=True)
    return analyze(pair, folder, side, logs, console, result.returncode)


def analyze(pair, folder, side, logs, console, returncode):
    frontend, = logs.glob('*frontend-go.log')
    events = sorted((int(t), msg) for path in (console, frontend)
                    for t, msg in re.findall(r'peer-timing (\d+) (.*)', path.read_text()))
    print(pair, side, events, flush=True)
    (folder / (side + '-events.json')).write_text(json.dumps(events, indent=2))
    launch, = [t for t, msg in events if msg.startswith('launch ')]
    stop, = [t for t, msg in events if msg.startswith('stopped ')]
    ready, = [t for t, msg in events if msg.startswith('healthy ')]
    public, = [t for t, msg in events if msg == 'public-create']
    connected = min(t for t, msg in events if t >= launch and msg == 'dial <nil>')
    refused = max(t for t, msg in events if stop - 1_000_000_000 <= t < connected and msg.startswith('dial ') and 'connection refused' in msg)
    creates = [(t, msg.split()[1:3]) for t, msg in events if msg.endswith('/CreateSchedule')]
    first, (channel, state) = creates[1]
    calls = (folder / 'history-peers' / side / 'calls.jsonl').read_text().splitlines()
    attempts = [row for row in map(json.loads, calls) if row['scenario'] == 'scheduler_unlimited_replay'
                and row['method'].endswith('/CreateSchedule')]
    codes = [row['code'] for row in attempts]
    passed = (returncode == 0 and codes == ['OK'] and attempts[0]['peer'] == '127.0.0.1:7234'
              and channel == creates[0][1][0] and len(creates) == 1 + len(attempts)
              and launch - stop >= 31_000_000_000 and ready <= public <= first)
    offsets = '|'.join(f'{(t-launch)/1e6:.3f}' for t in (refused, connected, ready, public, first))
    summary.append(f'|{pair}|{side}|{offsets}|{state}|{", ".join(codes)}|{"PASS" if passed else "FAIL"}|')
    print(summary[-1], flush=True)
    if os.getenv("SCHEDULER_CLEANUP_OBSERVE") == "true":
        cleanup_report(folder, side, events, calls, launch, connected, returncode)
    return passed


if __name__ == "__main__":
    assert os.environ["GITHUB_ACTIONS"] == "true" and os.environ["SQL_HOST"] == "127.0.0.1"
    assert os.environ["DYNAMIC_CONFIG"] == "config/scheduler-create.yaml"
    assert os.environ["HISTORY_TRACE"] == "true" and os.environ["EVALS_SCENARIO"] == "scheduler_unlimited"
    root = Path(os.environ["RESULTS"])
    if os.getenv("SCHEDULER_DELETE_LOSS") == "true":
        delete_loss(root / "delete-loss")
        sys.exit(0)
    failed = False
    for pair in range(1, 6):
        folder = root / f'pair-{pair}'
        folder.mkdir()
        for side in (('go', 'rust') if pair % 2 else ('rust', 'go')):
            try:
                if not sample(pair, folder, side):
                    failed = True
            except Exception:
                traceback.print_exc()
                summary.append(f'|{pair}|{side}| | | | | |incomplete|see artifacts|FAIL|')
                failed = True
        # Keep the original strict trace and PID checks in addition to timing.
        if subprocess.run([sys.executable, 'scripts/history-peers.py', 'report', folder]).returncode:
            failed = True
        report = 'Milliseconds from History process launch. Negative times precede launch.\n\n' + '\n'.join(summary) + '\n'
        (root / 'timing.md').write_text(report)
    with open(os.environ['GITHUB_STEP_SUMMARY'], 'a') as out:
        out.write(report)
    sys.exit(int(failed))
