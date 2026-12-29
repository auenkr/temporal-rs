"""Report observed public SDK deliveries separately from enabled options."""
from collections import Counter
import copy
import json
import os
from pathlib import Path
import runpy
import sys

sdk = runpy.run_path(str(Path(__file__).with_name('check-sdk-canary.py')))
load, require = sdk['load'], sdk['require']


def verify(rows, pickups):
    run = pickups[0]['Run']
    aid = pickups[0]['Activity']
    pids = {p['PID'] for p in pickups}
    workflow = [r for r in rows if r['kind'] == 'workflow' and r['run'] == run]
    keys = {(r['pid'], r['token']) for r in workflow if not r['query']}
    require(keys and all(pid in pids and len(token) == 64 for pid, token in keys), 'workflow owner')
    completions = [r for r in rows if r['kind'] == 'completion' and (r['pid'], r['token']) in keys]
    schedules = [r for r in completions if aid in r['schedules']]
    require(len(schedules) == 1 and schedules[0]['pid'] == pickups[0]['PID'], 'schedule owner')
    schedule = schedules[0]
    sticky = {(r['pid'], r['sticky']) for r in completions if r['sticky']}
    delivered = Counter()
    for row in workflow:
        if row['path'] == 'sticky':
            require((row['pid'], row['queue']) in sticky, 'unbound sticky delivery')
        elif row['path'] == 'normal':
            require(row['queue'] == 'sdk-canary', 'normal queue')
        else:
            require(row['path'] == 'inline', 'unknown workflow delivery')
        delivered[row['path'] + ('_query' if row['query'] else '')] += 1
    tasks = [r for r in rows if r['kind'] == 'activity' and r['run'] == run]
    callbacks = [r for r in rows if r['kind'] == 'callback' and r['pickup']['Run'] == run]
    require(len(tasks) == len(callbacks) == 2 and len({r['token'] for r in tasks}) == 2, 'delivery count')
    paths = []
    for pickup in pickups:
        task, = [t for t in tasks if t['attempt'] == pickup['Attempt']]
        callback, = [r for r in callbacks if r['pickup'] == pickup]
        require(task['pid'] == callback['pid'] == pickup['PID'] and task['id'] == aid
                and len(task['token']) == 64 and task['token'] == callback['token'], 'callback binding')
        if task['path'] == 'eager':
            require(schedule['schedules'][aid] and task['source'] == schedule['token']
                    and task['attempt'] == 1, 'eager grant')
        else:
            require(task['path'] == 'poll' and task['source'] == 'sdk-canary', 'activity poll')
        paths.append(task['path'])
    return dict(sticky_requested=bool(sticky), workflow=dict(delivered),
                eager_requested=schedule['schedules'][aid], activity=paths)


root = Path(sys.argv[1])
summary = {}
arms = ['gggg', 'rrrr']
rust_worker = os.getenv('CANARY_APP_RUST_WORKER') == 'true'
require(not rust_worker or os.getenv('CANARY_APP_MIXED') == 'true', 'expected mixed mode')
if os.getenv('CANARY_APP_MIXED') == 'true':
    arms = [arm for arm in sdk['ARMS'] if arm.endswith('r' if rust_worker else 'g')]
    require(len(arms) == 8 and (root / 'arms.txt').read_text().splitlines() == arms, 'wrong mixed plan')
for arm in arms:
    folder = root / arm / 'application'
    rows = [json.loads(line, object_pairs_hook=sdk['unique']) for line in (folder / 'dispatch.jsonl').read_text().splitlines()]
    require(Counter(r['kind'] for r in rows)['activity'] == 6 and
            sum(r['kind'] == 'callback' for r in rows) == 6, 'missing or extra activity')
    summary[arm] = {}
    for name in ('canary-01', 'canary-02', 'canary-03'):
        pickups = [load(folder / f'{name}-{i}.json') for i in (1, 2)]
        result = verify(rows, pickups)
        for reason in ('delivery count', 'callback binding', 'schedule owner'):
            bad = copy.deepcopy(rows)
            task = next(r for r in bad if r['kind'] == 'activity' and r['run'] == pickups[0]['Run'])
            if reason == 'delivery count':
                bad.remove(task)
            elif reason == 'callback binding':
                task['token'] = ''
            else:
                for r in bad:
                    if r['kind'] == 'completion':
                        r['schedules'].clear()
            try:
                verify(bad, pickups)
            except ValueError as err:
                require(str(err) == reason, 'unrelated dispatch rejection')
            else:
                raise ValueError('accepted ' + reason)
        summary[arm][name] = result
        print('SDK defaults', arm, name, json.dumps(result, sort_keys=True), 'controls=3')
    counts = Counter()
    for observation in summary[arm].values():
        counts.update(observation['workflow'])
        counts['sticky_requested'] += observation['sticky_requested']
        counts['eager_requested'] += observation['eager_requested']
        for attempt, path in enumerate(observation['activity'], 1):
            counts[f'attempt_{attempt}_{path}'] += 1
    print('Routing observed', arm, json.dumps(dict(counts), sort_keys=True))
output = Path(sys.argv[2]) if len(sys.argv) == 3 else root / 'dispatch.json'
output.write_text(json.dumps(summary, indent=2) + '\n')
